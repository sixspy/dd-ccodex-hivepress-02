"""蜜桶与桶批封存。"""
from __future__ import annotations

import secrets
from datetime import datetime, timezone

from backend import store
from backend.mutex import acquire, release, require_holder
from backend.policy import PolicyError


def list_drums(conn) -> list[dict]:
    return store.fetchall(conn, "SELECT * FROM drum_units ORDER BY drum_code")


def get_drum(conn, drum_id: int) -> dict | None:
    return store.fetchone(conn, "SELECT * FROM drum_units WHERE id=?", (drum_id,))


def create_drum(
    conn,
    *,
    drum_code: str,
    capacity_kg: float,
    actor: str,
) -> dict:
    now = datetime.now(timezone.utc).isoformat()
    cur = conn.execute(
        """INSERT INTO drum_units(drum_code, capacity_kg, residual_kg, cold_slot, status, updated_at)
           VALUES (?,?,0,'','空桶',?)""",
        (drum_code, capacity_kg, now),
    )
    did = cur.lastrowid
    store.write_journal(conn, actor, "drum.create", f"drum:{did}", {"drum_code": drum_code})
    conn.commit()
    return get_drum(conn, did)


def list_fills(conn, drum_id: int | None = None) -> list[dict]:
    select_cols = (
        "f.*, d.drum_code, s.session_code, "
        "s.closed AS session_closed, s.close_gen AS session_close_gen, "
        "s.close_token AS session_close_token"
    )
    if drum_id is None:
        return store.fetchall(
            conn,
            f"""
            SELECT {select_cols}
            FROM drum_fills f
            JOIN drum_units d ON d.id=f.drum_id
            JOIN extract_sessions s ON s.id=f.session_id
            ORDER BY f.id DESC
            """,
        )
    return store.fetchall(
        conn,
        f"""
        SELECT {select_cols}
        FROM drum_fills f
        JOIN drum_units d ON d.id=f.drum_id
        JOIN extract_sessions s ON s.id=f.session_id
        WHERE f.drum_id=?
        ORDER BY f.id DESC
        """,
        (drum_id,),
    )


def get_fill(conn, fill_id: int) -> dict | None:
    return store.fetchone(
        conn,
        """
        SELECT f.*, d.drum_code, d.capacity_kg, d.residual_kg,
               s.session_code, s.closed AS session_closed,
               s.close_gen AS session_close_gen, s.close_token AS session_close_token
        FROM drum_fills f
        JOIN drum_units d ON d.id=f.drum_id
        JOIN extract_sessions s ON s.id=f.session_id
        WHERE f.id=?
        """,
        (fill_id,),
    )


def draft_fill(
    conn,
    *,
    fill_code: str,
    session_id: int,
    drum_id: int,
    kg_filled: float,
    as_shadow: bool,
    actor: str,
) -> dict:
    drum = get_drum(conn, drum_id)
    if not drum:
        raise LookupError("蜜桶不存在")
    session = store.fetchone(conn, "SELECT * FROM extract_sessions WHERE id=?", (session_id,))
    if not session:
        raise LookupError("场次不存在")
    if float(kg_filled) <= 0:
        raise PolicyError("入桶公斤须为正")
    if float(drum["residual_kg"]) + float(kg_filled) > float(drum["capacity_kg"]) + 1e-9:
        raise PolicyError("超过蜜桶容量")

    lock_name = f"drum:{drum_id}"
    acquire(conn, lock_name, actor)
    try:
        require_holder(conn, lock_name, actor)
        now = datetime.now(timezone.utc).isoformat()
        status = "影子" if as_shadow else "草稿"
        cur = conn.execute(
            """INSERT INTO drum_fills(
                 fill_code, session_id, drum_id, kg_filled, sealed, seal_token, sealed_at,
                 is_shadow, status, operator, created_at
               ) VALUES (?,?,?,?,0,'','',?,?,?,?)""",
            (
                fill_code,
                session_id,
                drum_id,
                kg_filled,
                1 if as_shadow else 0,
                status,
                actor,
                now,
            ),
        )
        fid = cur.lastrowid
        store.write_journal(
            conn,
            actor,
            "fill.draft",
            f"fill:{fid}",
            {"kg": kg_filled, "shadow": as_shadow},
        )
        conn.commit()
    finally:
        release(conn, lock_name, actor)
    return get_fill(conn, fid)


def _record_seal_rejection(
    conn, *, fill_id: int, session_id: int, actor: str, reason: str
) -> None:
    """拒写审计：独立短事务落 event_journal，供操作审计页/对账追溯。"""
    store.write_journal(
        conn,
        actor,
        "fill.seal.rejected",
        f"fill:{fill_id}",
        {"session_id": session_id, "reason": reason},
    )
    conn.commit()


def seal_fill(conn, fill_id: int, actor: str) -> dict:
    """正式封桶（hivepress-02 甲路线，联改封桶端）。

    铁律：场次结场校验、结场代次/戳双外键对齐、正式封桶落表必须在
    【同一数据库事务】内完成（BEGIN IMMEDIATE 持写锁）。
    未结场或结场令牌缺失 → 回滚并拒写，正式封桶区零新增行；
    事务提交失败 → 整体回滚，不得留下 seal_token 脏行或桶余量。
    """
    fill = get_fill(conn, fill_id)
    if not fill:
        raise LookupError("桶批不存在")
    if fill["sealed"]:
        raise PolicyError("桶批已封存")

    lock_name = f"drum:{fill['drum_id']}"
    acquire(conn, lock_name, actor)
    try:
        require_holder(conn, lock_name, actor)

        # 清掉异常请求可能残留的未决事务，保证下面的 IMMEDIATE 是新事务
        if conn.in_transaction:
            conn.rollback()
        conn.execute("BEGIN IMMEDIATE")
        try:
            session = store.fetchone(
                conn,
                "SELECT * FROM extract_sessions WHERE id=?",
                (fill["session_id"],),
            )
            if not session:
                raise LookupError("场次不存在")

            close_gen = int(session["close_gen"] or 0)
            close_token = session["close_token"] or ""
            stamp = store.fetchone(
                conn,
                "SELECT id, close_gen, close_token FROM session_close_stamps "
                "WHERE session_id=?",
                (session["id"],),
            )

            if not session["closed"]:
                conn.rollback()
                reason = "摇蜜场次未结场，禁止正式封桶"
                _record_seal_rejection(
                    conn, fill_id=fill_id, session_id=session["id"],
                    actor=actor, reason=reason,
                )
                raise PolicyError(reason)

            if (
                close_gen <= 0
                or not close_token
                or not stamp
                or int(stamp["close_gen"] or 0) != close_gen
                or stamp["close_token"] != close_token
            ):
                conn.rollback()
                reason = "结场代次/结场戳令牌缺失或不对齐，禁止正式封桶"
                _record_seal_rejection(
                    conn, fill_id=fill_id, session_id=session["id"],
                    actor=actor, reason=reason,
                )
                raise PolicyError(reason)

            # 锁内二次确认桶批仍未封（防双落戳重复封同一桶批）
            fresh_fill = store.fetchone(
                conn, "SELECT sealed FROM drum_fills WHERE id=?", (fill_id,)
            )
            if not fresh_fill or fresh_fill["sealed"]:
                conn.rollback()
                raise PolicyError("桶批已封存")

            now = datetime.now(timezone.utc).isoformat()
            seal_no = secrets.token_hex(8)  # 封桶号 / 封桶戳
            cur = conn.execute(
                """
                UPDATE drum_fills
                   SET sealed=1, seal_token=?, sealed_at=?, is_shadow=0,
                       status='已封存', close_gen=?, close_token=?,
                       close_stamp_id=?
                 WHERE id=? AND sealed=0
                """,
                (
                    seal_no,
                    now,
                    close_gen,
                    close_token,
                    stamp["id"],
                    fill_id,
                ),
            )
            if cur.rowcount != 1:
                raise PolicyError("封桶落表失败：桶批状态已变化")

            new_residual = float(fill["residual_kg"]) + float(fill["kg_filled"])
            conn.execute(
                """
                UPDATE drum_units
                   SET residual_kg=?, status=?, updated_at=?
                 WHERE id=?
                """,
                (new_residual, "有蜜", now, fill["drum_id"]),
            )
            store.write_journal(
                conn,
                actor,
                "fill.seal",
                f"fill:{fill_id}",
                {
                    "seal_token": seal_no,
                    "close_gen": close_gen,
                    "close_token": close_token,
                    "close_stamp_id": stamp["id"],
                },
            )
            conn.commit()
        except Exception:
            # 校验失败已自行 rollback+审计；这里兜底回滚任何未提交写（含提交失败注入）
            if conn.in_transaction:
                conn.rollback()
            raise
    finally:
        release(conn, lock_name, actor)
    return get_fill(conn, fill_id)


def seal_guard_report(conn) -> dict:
    """对账看板·封桶对齐核验：正式区脏影（未结场/令牌缺失/双外键错位）计数。

    「未结场封桶视作脏影」——任何 sealed=1 但结场戳未对齐的行都计入
    dirty_shadow_seals，并列出前若干行供审计追溯。
    """
    rows = store.fetchall(
        conn,
        """
        SELECT f.id AS fill_id, f.fill_code, f.sealed,
               f.close_gen AS fcg, f.close_token AS fct, f.close_stamp_id,
               s.id AS session_id, s.session_code, s.closed,
               s.close_gen AS scg, s.close_token AS sct
        FROM drum_fills f
        JOIN extract_sessions s ON s.id = f.session_id
        """,
    )
    formal = [r for r in rows if r["sealed"]]
    dirty_unclosed: list[dict] = []
    token_missing: list[dict] = []
    misaligned: list[dict] = []
    for r in formal:
        is_unclosed = not r["closed"]
        is_token_missing = (
            not r["fct"] or not r["sct"] or int(r["fcg"] or 0) <= 0 or int(r["scg"] or 0) <= 0
        )
        is_misaligned = (
            not r["close_stamp_id"]
            or r["fct"] != r["sct"]
            or int(r["fcg"] or 0) != int(r["scg"] or 0)
        )
        if is_unclosed:
            dirty_unclosed.append(r)
        if is_token_missing:
            token_missing.append(r)
        if is_misaligned or is_token_missing or is_unclosed:
            misaligned.append(r)

    def brief(r: dict) -> dict:
        return {
            "fill_id": r["fill_id"],
            "fill_code": r["fill_code"],
            "session_id": r["session_id"],
            "session_code": r["session_code"],
            "session_closed": int(r["closed"] or 0),
            "fill_close_gen": r["fcg"],
            "session_close_gen": r["scg"],
            "close_stamp_id": r["close_stamp_id"],
        }

    dirty_ids = {r["fill_id"] for r in misaligned}
    return {
        "formal_seals": len(formal),
        "aligned_seals": len(formal) - len(dirty_ids),
        "dirty_shadow_seals": len(dirty_ids),
        "unclosed_formal_seals": len(dirty_unclosed),
        "token_missing_seals": len(token_missing),
        "misaligned_seals": len(misaligned),
        "dirty_rows": [brief(r) for r in misaligned[:50]],
    }


def place_cold(conn, drum_id: int, slot_code: str, fill_id: int | None, actor: str) -> dict:
    drum = get_drum(conn, drum_id)
    if not drum:
        raise LookupError("蜜桶不存在")
    if fill_id is not None:
        fill = get_fill(conn, fill_id)
        if not fill or fill["drum_id"] != drum_id:
            raise PolicyError("桶批与蜜桶不匹配")
        if not fill["sealed"]:
            raise PolicyError("未封存桶批禁止入冷位")
    now = datetime.now(timezone.utc).isoformat()
    conn.execute(
        "UPDATE drum_units SET cold_slot=?, updated_at=? WHERE id=?",
        (slot_code, now, drum_id),
    )
    cur = conn.execute(
        """INSERT INTO cold_placements(drum_id, slot_code, fill_id, placed_at, operator)
           VALUES (?,?,?,?,?)""",
        (drum_id, slot_code, fill_id, now, actor),
    )
    pid = cur.lastrowid
    store.write_journal(
        conn, actor, "cold.place", f"placement:{pid}", {"slot": slot_code}
    )
    conn.commit()
    return store.fetchone(conn, "SELECT * FROM cold_placements WHERE id=?", (pid,))


def drum_board(conn) -> dict:
    drums = list_drums(conn)
    fills = list_fills(conn)
    sealed = sum(1 for f in fills if f["sealed"])
    return {
        "drum_count": len(drums),
        "fill_count": len(fills),
        "sealed_fills": sealed,
        "residual_kg_total": round(sum(float(d["residual_kg"]) for d in drums), 2),
        "seal_guard": seal_guard_report(conn),
    }
