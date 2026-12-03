"""hivepress-02 · 争用失败测（race_seal）。

盯点：结场戳与封桶戳在并发双落戳（结场 × 封桶）下错位。
硬口径：
  - 结场/封桶令牌缺失（旧布尔位 close 状态）时，即使封桶请求先到，正式封桶区仍须为空；
  - 高压并发双请求（≥110 轮，本文件 120 轮）后，正式区不得有
    「sealed=1 且 session.closed=0」脏行，也不得有结场代次/戳不对齐的脏影；
  - 并发下不得出现 5xx 事务撕裂；同一场次双结场只能落一枚结场戳。

配套独立脚本：scripts/race_hp_f02_seal.py（默认 128 轮双请求，压迫目标 >110）。
"""
from __future__ import annotations

import os
import sqlite3
import threading
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import pytest

PRESSURE_ROUNDS = 120  # > 110


def _db_path() -> Path:
    return Path(os.environ["HIVEPRESS_DB"])


def raw_conn() -> sqlite3.Connection:
    c = sqlite3.connect(str(_db_path()))
    c.row_factory = sqlite3.Row
    c.execute("PRAGMA busy_timeout=8000")
    return c


def _humid_on(client, auth) -> None:
    r = client.patch(
        "/api/stubs/humid", headers=auth, json={"linked": True, "last_rh": 52}
    )
    assert r.status_code == 200, r.text


def _new_locked_super(client, auth) -> int:
    supers = client.get("/api/supers?colony_id=2", headers=auth).json()
    assert supers
    return supers[0]["id"]


def _make_round(client, auth, tag: str, sup_id: int) -> dict:
    drum = client.post(
        "/api/drums", headers=auth,
        json={"drum_code": f"D-F02R-{tag}", "capacity_kg": 1000},
    )
    assert drum.status_code == 200, drum.text
    did = drum.json()["id"]
    sess = client.post(
        "/api/sessions", headers=auth,
        json={"session_code": f"EX-F02R-{tag}", "colony_id": 2,
              "super_ids": [sup_id], "note": "race round"},
    )
    assert sess.status_code == 200, sess.text
    sid = sess.json()["id"]
    fill = client.post(
        "/api/fills", headers=auth,
        json={"fill_code": f"F-F02R-{tag}", "session_id": sid,
              "drum_id": did, "kg_filled": 1.0, "as_shadow": False},
    )
    assert fill.status_code == 200, fill.text
    return {"sid": sid, "fid": fill.json()["id"], "did": did}


def _integrity_snapshot() -> dict:
    c = raw_conn()
    try:
        cols_s = {r[1] for r in c.execute("PRAGMA table_info(extract_sessions)")}
        cols_f = {r[1] for r in c.execute("PRAGMA table_info(drum_fills)")}
        dirty = c.execute(
            """
            SELECT COUNT(*) FROM drum_fills f
            JOIN extract_sessions s ON s.id=f.session_id
            WHERE f.sealed=1 AND s.closed=0
            """
        ).fetchone()[0]
        result = {"dirty_unclosed_formal": int(dirty), "alignment_columns":
                  {"session": sorted(cols_s & {"close_gen", "close_token"}),
                   "fill": sorted(cols_f & {"close_gen", "close_token", "close_stamp_id"})}}
        if {"close_gen", "close_token"} <= cols_s and {"close_gen", "close_token"} <= cols_f:
            result["misaligned"] = int(c.execute(
                """
                SELECT COUNT(*) FROM drum_fills f
                JOIN extract_sessions s ON s.id=f.session_id
                WHERE f.sealed=1 AND (
                      COALESCE(f.close_token,'')='' OR COALESCE(s.close_token,'')=''
                      OR f.close_token <> s.close_token OR f.close_gen <> s.close_gen)
                """
            ).fetchone()[0])
            result["missing_token_formal"] = int(c.execute(
                """
                SELECT COUNT(*) FROM drum_fills f
                JOIN extract_sessions s ON s.id=f.session_id
                WHERE f.sealed=1 AND (COALESCE(f.close_token,'')='' OR COALESCE(s.close_token,'')='')
                """
            ).fetchone()[0])
        else:
            # 旧种子库没有对齐列：甲/蜂核02 口径下这本身就是红
            result["misaligned"] = None
            result["missing_token_formal"] = None
        stamp_table = c.execute(
            "SELECT COUNT(*) FROM sqlite_master WHERE type='table' AND name='session_close_stamps'"
        ).fetchone()[0]
        result["close_stamp_rows"] = (
            int(c.execute("SELECT COUNT(*) FROM session_close_stamps").fetchone()[0])
            if stamp_table else 0
        )
        return result
    finally:
        c.close()


# ---------------------------------------------------------------------------
# 1. 令牌缺失双落戳：closed 布尔位为真但无结场代次/戳，封桶必须仍被拒、正式区仍空
# ---------------------------------------------------------------------------
def test_f02r_token_missing_double_stamp_formal_area_stays_empty(client, auth):
    _humid_on(client, auth)
    sup_id = _new_locked_super(client, auth)
    chain = _make_round(client, auth, "TOKENMISS", sup_id)
    sid, fid = chain["sid"], chain["fid"]

    # 用裸 SQL 制造「结场戳令牌缺失」的错位状态：旧 close 只置 closed=1，不发代次/戳。
    c = raw_conn()
    try:
        cols_s = {r[1] for r in c.execute("PRAGMA table_info(extract_sessions)")}
        token_col = "close_token" in cols_s and "close_gen" in cols_s
        c.execute(
            "UPDATE extract_sessions SET closed=1, status='已结场', "
            "closed_at=? WHERE id=?",
            ("2026-12-03T00:00:00+00:00", sid),
        )
        c.commit()
        if token_col:
            srow = c.execute(
                "SELECT closed, COALESCE(close_token,'') AS ct, COALESCE(close_gen,0) AS cg "
                "FROM extract_sessions WHERE id=?", (sid,)
            ).fetchone()
            token_present = bool(srow["ct"]) and int(srow["cg"]) > 0
        else:
            # 旧种子库根本没有结场代次/戳列：令牌必然缺失
            token_present = False
    finally:
        c.close()

    resp = client.post(f"/api/fills/{fid}/seal", headers=auth)
    # 无论新旧库，令牌缺失都必须拒封（修复后旧裸状态也会被甲事务闸拦下）
    assert resp.status_code == 400, (
        f"结场令牌缺失时禁止正式封桶，却返回 {resp.status_code}: {resp.text}"
    )
    if token_present:
        assert "令牌" in resp.json()["detail"] or "未结场" in resp.json()["detail"]

    c = raw_conn()
    try:
        row = c.execute(
            "SELECT sealed, seal_token FROM drum_fills WHERE id=?", (fid,)
        ).fetchone()
        assert row["sealed"] == 0, f"令牌缺失双落戳写出正式脏行: {dict(row)}"
        assert row["seal_token"] == ""
        dirty = c.execute(
            """
            SELECT COUNT(*) FROM drum_fills f JOIN extract_sessions s ON s.id=f.session_id
            WHERE f.sealed=1 AND s.closed=0
            """
        ).fetchone()[0]
        assert dirty == 0
    finally:
        c.close()

    snap = _integrity_snapshot()
    assert snap["dirty_unclosed_formal"] == 0


# ---------------------------------------------------------------------------
# 2. 高压并发双请求：120 轮「结场 × 封桶」屏障齐发
# ---------------------------------------------------------------------------
def test_f02r_concurrent_close_seal_pressure_120_pairs(client, auth):
    _humid_on(client, auth)
    sup_id = _new_locked_super(client, auth)

    statuses = {"close": [], "seal": []}
    errors: list[str] = []

    def run_round(i: int) -> None:
        tag = f"P{i:03d}"
        try:
            ch = _make_round(client, auth, tag, sup_id)
        except AssertionError as e:
            errors.append(f"setup round {i}: {e}")
            return
        sid, fid = ch["sid"], ch["fid"]
        barrier = threading.Barrier(2)

        def close_job():
            barrier.wait()
            return client.post(f"/api/sessions/{sid}/close", headers=auth)

        def seal_job():
            barrier.wait()
            return client.post(f"/api/fills/{fid}/seal", headers=auth)

        with ThreadPoolExecutor(max_workers=2) as ex:
            rc = ex.submit(close_job)
            rs = ex.submit(seal_job)
            resp_c = rc.result()
            resp_s = rs.result()
        statuses["close"].append(resp_c.status_code)
        statuses["seal"].append(resp_s.status_code)
        if resp_c.status_code != 200:
            errors.append(f"round {i} close {resp_c.status_code}: {resp_c.text[:200]}")
        if resp_s.status_code not in (200, 400):
            errors.append(f"round {i} seal {resp_s.status_code}: {resp_s.text[:200]}")

    for i in range(1, PRESSURE_ROUNDS + 1):
        run_round(i)

    assert not errors, "并发双落戳出现非预期响应/5xx:\n" + "\n".join(errors[:10])

    # 每轮一个结场：close 全部 200（每场次只结一次）
    assert len(statuses["close"]) == PRESSURE_ROUNDS
    assert all(code == 200 for code in statuses["close"]), statuses["close"]
    # 封桶只允许两种结局：200（结场先落戳并对齐升正）或 400（封桶先读未结场被拒）
    assert set(statuses["seal"]) <= {200, 400}, statuses["seal"]
    assert statuses["seal"].count(200) + statuses["seal"].count(400) == PRESSURE_ROUNDS

    snap = _integrity_snapshot()
    assert snap["dirty_unclosed_formal"] == 0, snap
    # 甲/蜂核02：双外键对齐列必须存在且全量对齐
    assert snap["alignment_columns"]["session"] == ["close_gen", "close_token"], snap
    assert set(snap["alignment_columns"]["fill"]) >= {"close_gen", "close_token", "close_stamp_id"}, snap
    assert snap["misaligned"] == 0, f"并发后存在结场/封桶错位脏影: {snap}"
    assert snap["missing_token_formal"] == 0, snap
    assert snap["close_stamp_rows"] == PRESSURE_ROUNDS, (
        f"结场戳台账应每场次一枚，实际 {snap['close_stamp_rows']}"
    )


# ---------------------------------------------------------------------------
# 3. 同场次双结场竞争：只能落一枚结场戳，随后封桶对齐成功
# ---------------------------------------------------------------------------
def test_f02r_double_close_single_stamp_then_aligned_seal(client, auth):
    _humid_on(client, auth)
    sup_id = _new_locked_super(client, auth)
    ch = _make_round(client, auth, "DBLCLOSE", sup_id)
    sid, fid = ch["sid"], ch["fid"]
    barrier = threading.Barrier(2)

    def close_one():
        barrier.wait()
        return client.post(f"/api/sessions/{sid}/close", headers=auth)

    with ThreadPoolExecutor(max_workers=2) as ex:
        r1 = ex.submit(close_one)
        r2 = ex.submit(close_one)
        resp1, resp2 = r1.result(), r2.result()

    codes = sorted([resp1.status_code, resp2.status_code])
    assert codes == [200, 400], f"双结场应一成一拒，实际 {codes} {resp1.text} {resp2.text}"

    stamps = fetchall_stamps(sid)
    assert len(stamps) == 1, f"双落戳不得产生两枚结场戳: {stamps}"
    assert int(stamps[0]["close_gen"]) == 1
    assert stamps[0]["close_token"]

    seal = client.post(f"/api/fills/{fid}/seal", headers=auth)
    assert seal.status_code == 200, seal.text
    sf = seal.json()
    assert sf["sealed"] == 1
    assert sf["close_token"] == stamps[0]["close_token"]
    assert int(sf["close_gen"]) == int(stamps[0]["close_gen"])


def fetchall_stamps(sid: int) -> list[dict]:
    c = raw_conn()
    try:
        has_table = c.execute(
            "SELECT COUNT(*) FROM sqlite_master WHERE type='table' AND name='session_close_stamps'"
        ).fetchone()[0]
        if not has_table:
            return []
        return [dict(r) for r in c.execute(
            "SELECT * FROM session_close_stamps WHERE session_id=?", (sid,)
        ).fetchall()]
    finally:
        c.close()
