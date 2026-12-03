"""hivepress-02 · 失败测甲（close_seal）。

能力主链：场次未结场禁正式封桶。
甲路线（本枪选定，禁与乙混搭）：
  场次结场校验与正式封桶落表必须在【同一数据库事务】内完成；
  结场代次(close_gen)与结场戳(close_token)同结场戳台账双外键对齐到封桶行；
  事务提交失败 / 校验失败时，正式封桶区保持零新增行（不得留下 seal_token 脏行）。

本文件先于源码修复运行：在种子代码上应整体挂红（缺结场代次/戳、缺同事务对齐）。
"""
from __future__ import annotations

import inspect
import os
import sqlite3
from datetime import datetime, timezone
from pathlib import Path

import pytest


def _db_path() -> Path:
    return Path(os.environ["HIVEPRESS_DB"])


def raw_conn() -> sqlite3.Connection:
    c = sqlite3.connect(str(_db_path()))
    c.row_factory = sqlite3.Row
    c.execute("PRAGMA foreign_keys=ON")
    return c


def fetchone(sql: str, args: tuple = ()) -> dict | None:
    c = raw_conn()
    try:
        row = c.execute(sql, args).fetchone()
        return dict(row) if row else None
    finally:
        c.close()


def fetchall(sql: str, args: tuple = ()) -> list[dict]:
    c = raw_conn()
    try:
        return [dict(r) for r in c.execute(sql, args).fetchall()]
    finally:
        c.close()


def prepare_chain(client, auth, tag: str, *, kg: float = 12.0) -> dict:
    """夹具：锁定蜂群(colony 2 种子已锁) + 接通湿度计 + 开未结场次 + 建桶 + 起草桶批。"""
    r = client.patch(
        "/api/stubs/humid", headers=auth, json={"linked": True, "last_rh": 52}
    )
    assert r.status_code == 200, r.text
    supers = client.get("/api/supers?colony_id=2", headers=auth).json()
    assert supers, "种子蜂群 2 应有继箱"
    sup_id = supers[0]["id"]

    drum = client.post(
        "/api/drums",
        headers=auth,
        json={"drum_code": f"D-F02A-{tag}", "capacity_kg": 500},
    )
    assert drum.status_code == 200, drum.text
    did = drum.json()["id"]

    sess = client.post(
        "/api/sessions",
        headers=auth,
        json={
            "session_code": f"EX-F02A-{tag}",
            "colony_id": 2,
            "super_ids": [sup_id],
            "note": "hp_f02 close_seal 夹具",
        },
    )
    assert sess.status_code == 200, sess.text
    sid = sess.json()["id"]

    fill = client.post(
        "/api/fills",
        headers=auth,
        json={
            "fill_code": f"F-F02A-{tag}",
            "session_id": sid,
            "drum_id": did,
            "kg_filled": kg,
            "as_shadow": False,
        },
    )
    assert fill.status_code == 200, fill.text
    fid = fill.json()["id"]
    return {"sid": sid, "fid": fid, "did": did, "sup_id": sup_id}


# ---------------------------------------------------------------------------
# 0. 事故复现夹具：「未结场次却落正式封桶戳」
# ---------------------------------------------------------------------------
def test_f02a_repro_unclosed_session_seal_attempt_leaves_no_formal_stamp(client, auth):
    """未结场直接请求正式封桶：必须 400，且正式封桶区零新增封桶戳行。"""
    chain = prepare_chain(client, auth, "REPRO")
    sid, fid = chain["sid"], chain["fid"]

    before = fetchone("SELECT COUNT(*) AS n FROM drum_fills WHERE sealed=1")["n"]

    resp = client.post(f"/api/fills/{fid}/seal", headers=auth)
    assert resp.status_code == 400, resp.text
    assert "未结场" in resp.json()["detail"]

    fill = fetchone("SELECT * FROM drum_fills WHERE id=?", (fid,))
    assert fill is not None
    assert fill["sealed"] == 0, "未结场不得写出正式封桶戳（sealed 必须为 0）"
    assert fill["seal_token"] == "", "未结场不得生成封桶号/封桶戳令牌"

    session = fetchone("SELECT closed FROM extract_sessions WHERE id=?", (sid,))
    assert session["closed"] == 0

    after = fetchone("SELECT COUNT(*) AS n FROM drum_fills WHERE sealed=1")["n"]
    assert after == before, "拒写后正式封桶区不得新增行"

    dirty = fetchall(
        """
        SELECT f.id FROM drum_fills f
        JOIN extract_sessions s ON s.id = f.session_id
        WHERE f.sealed=1 AND s.closed=0
        """
    )
    assert dirty == [], f"复现事故：未结场出现正式封桶脏行 {dirty}"


# ---------------------------------------------------------------------------
# 1. 甲路线·结场端：结场必须落下「结场代次 + 结场戳令牌 + 台账」
# ---------------------------------------------------------------------------
def test_f02a_close_persists_generation_and_token_stamp(client, auth):
    chain = prepare_chain(client, auth, "CLOSESTAMP")
    sid = chain["sid"]

    resp = client.post(f"/api/sessions/{sid}/close", headers=auth)
    assert resp.status_code == 200, resp.text
    body = resp.json()
    assert body["closed"] == 1
    assert int(body.get("close_gen", 0)) >= 1, "结场必须推进结场代次 close_gen"
    token = body.get("close_token") or ""
    assert isinstance(token, str) and token.startswith("CLS-") and len(token) > 8, (
        f"结场必须颁发结场戳令牌 close_token，实际={token!r}"
    )

    row = fetchone(
        "SELECT closed, close_gen, close_token FROM extract_sessions WHERE id=?",
        (sid,),
    )
    assert row["closed"] == 1
    assert row["close_gen"] == body["close_gen"]
    assert row["close_token"] == token

    stamp = fetchone(
        "SELECT * FROM session_close_stamps WHERE session_id=?", (sid,)
    )
    assert stamp is not None, "结场戳必须落 session_close_stamps 台账（双外键之一）"
    assert stamp["close_gen"] == row["close_gen"]
    assert stamp["close_token"] == token
    assert stamp["close_token"] not in ("", None)


# ---------------------------------------------------------------------------
# 2. 甲路线·封桶端：正式封桶行必须与结场代次/戳双外键对齐
# ---------------------------------------------------------------------------
def test_f02a_formal_seal_aligns_close_generation_and_seal_number(client, auth):
    chain = prepare_chain(client, auth, "ALIGN")
    sid, fid, did = chain["sid"], chain["fid"], chain["did"]

    closed = client.post(f"/api/sessions/{sid}/close", headers=auth)
    assert closed.status_code == 200, closed.text
    sess = closed.json()

    sealed = client.post(f"/api/fills/{fid}/seal", headers=auth)
    assert sealed.status_code == 200, sealed.text
    sf = sealed.json()
    assert sf["sealed"] == 1
    seal_no = sf.get("seal_token") or ""
    assert len(seal_no) >= 8, "正式封桶必须写封桶号 seal_token"

    # 双外键对齐：封桶行的结场代次/戳必须等于该场次当前结场戳
    assert int(sf.get("close_gen", 0)) == int(sess["close_gen"]), (
        "封桶行 close_gen 必须与结场代次对齐"
    )
    assert sf.get("close_token") == sess["close_token"], (
        "封桶行 close_token 必须与结场戳对齐"
    )
    assert sf.get("close_stamp_id") is not None, "封桶行必须外键指向结场戳台账行"

    joined = fetchone(
        """
        SELECT f.sealed, f.seal_token AS f_seal_no,
               f.close_gen AS fcg, f.close_token AS fct, f.close_stamp_id,
               s.close_gen AS scg, s.close_token AS sct, s.closed
        FROM drum_fills f JOIN extract_sessions s ON s.id=f.session_id
        WHERE f.id=?
        """,
        (fid,),
    )
    assert joined["sealed"] == 1 and joined["closed"] == 1
    assert joined["fcg"] == joined["scg"] >= 1
    assert joined["fct"] == joined["sct"] and joined["fct"] != ""
    stamp = fetchone("SELECT id FROM session_close_stamps WHERE id=?",
                     (joined["close_stamp_id"],))
    assert stamp is not None

    drum = fetchone("SELECT residual_kg, status FROM drum_units WHERE id=?", (did,))
    assert abs(float(drum["residual_kg"]) - 12.0) < 1e-6
    assert drum["status"] == "有蜜"

    # 对账口径：正式区不得存在任何错位/脏影封桶
    mis = fetchall(
        """
        SELECT f.id FROM drum_fills f JOIN extract_sessions s ON s.id=f.session_id
        WHERE f.sealed=1 AND (
              s.closed=0 OR COALESCE(f.close_token,'')='' OR COALESCE(s.close_token,'')=''
              OR f.close_token <> s.close_token OR f.close_gen <> s.close_gen)
        """
    )
    assert mis == [], f"正式封桶区存在未对齐脏影: {mis}"


# ---------------------------------------------------------------------------
# 3. 甲路线·事务性：封桶主事务提交失败时，正式封桶区零新增行
# ---------------------------------------------------------------------------
class _CommitFaultConn:
    """连接代理：把 seal_fill 主事务自身发起的那一次 commit 替换为注入失败。

    其余调用（execute/rollback/其它 commit）全部透传真实 sqlite 连接，
    因此 acquire/release 互斥台账的提交行为保持真实。
    """

    def __init__(self, real: sqlite3.Connection):
        self._real = real
        self.armed = False
        self.injected = False

    def __getattr__(self, name: str):
        return getattr(self._real, name)

    def commit(self):  # noqa: D401
        caller = inspect.currentframe().f_back
        if (
            self.armed
            and not self.injected
            and caller is not None
            and caller.f_code.co_name == "seal_fill"
        ):
            self.injected = True
            raise sqlite3.OperationalError("hp_f02 注入：封桶事务提交失败")
        return self._real.commit()

    def rollback(self):
        return self._real.rollback()


def test_f02a_commit_failure_rolls_back_formal_seal(client, auth):
    from backend import drum_flow

    chain = prepare_chain(client, auth, "COMMITFAIL")
    sid, fid, did = chain["sid"], chain["fid"], chain["did"]
    assert client.post(f"/api/sessions/{sid}/close", headers=auth).status_code == 200

    real = sqlite3.connect(str(_db_path()))
    real.row_factory = sqlite3.Row
    real.execute("PRAGMA foreign_keys=ON")
    proxy = _CommitFaultConn(real)
    proxy.armed = True

    # 直接走蜜桶封存服务（与 API 同一函数），主事务提交被注入失败
    with pytest.raises(sqlite3.OperationalError, match="注入"):
        drum_flow.seal_fill(proxy, fid, "keeper")

    real.close()

    # 关键甲口径：提交失败后正式封桶区保持零新增/零落戳
    fill = fetchone("SELECT sealed, seal_token, close_token FROM drum_fills WHERE id=?", (fid,))
    assert fill["sealed"] == 0, f"事务提交失败却留下正式封桶行: {fill}"
    assert fill["seal_token"] == "", "事务提交失败不得留下封桶号"

    formal = fetchall(
        "SELECT id, seal_token FROM drum_fills WHERE id=? AND sealed=1", (fid,)
    )
    assert formal == [], "提交失败时正式封桶区必须保持零新增行"

    drum = fetchone("SELECT residual_kg FROM drum_units WHERE id=?", (did,))
    assert abs(float(drum["residual_kg"])) < 1e-9, "封桶回滚后桶余量不得计入"


def test_f02a_audit_journal_records_close_and_seal(client, auth):
    """审计链：结场/封桶事件必须进 event_journal，且载荷带对齐令牌。"""
    chain = prepare_chain(client, auth, "AUDIT")
    sid, fid = chain["sid"], chain["fid"]
    client.post(f"/api/sessions/{sid}/close", headers=auth)
    client.post(f"/api/fills/{fid}/seal", headers=auth)

    journals = fetchall(
        "SELECT verb, subject, payload FROM event_journal WHERE subject IN (?,?) "
        "ORDER BY id",
        (f"session:{sid}", f"fill:{fid}"),
    )
    verbs = {j["verb"] for j in journals}
    assert "extract.close" in verbs
    assert "fill.seal" in verbs
    seal_j = next(j for j in journals if j["verb"] == "fill.seal")
    payload = __import__("json").loads(seal_j["payload"])
    assert payload.get("seal_token")
    assert payload.get("close_token")
    assert int(payload.get("close_gen", 0)) >= 1
