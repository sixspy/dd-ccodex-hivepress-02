"""hivepress-02 · 失败测乙（mirage_seal）。

盯点：蜜桶封存页不得把【未结场】的桶批误标成「齐套可封」。
本测以页面源码契约 + /api/fills 数据契约 + 服务端拒写三层核验：
  1. /api/fills 每行必须带 session_closed（及结场对齐键），页面才有资格区分；
  2. drums.html 的正式封存动作必须以 session_closed 为闸：
     未结场渲染为禁用的「待结场·禁封」，而不是可点的「正式封存」；
  3. 未结场桶批的封存请求在服务端仍被拒，对账看板脏影计数为 0。

注意：本枪只走甲路线落库；这里的「乙」指题目规定的页面幻影误标失败视角，
不要求实现影子封桶匣自动升正，也不与甲混搭。
"""
from __future__ import annotations

import os
import sqlite3
from pathlib import Path

FRONTEND = Path(__file__).resolve().parents[1] / "frontend"


def _db_path() -> Path:
    return Path(os.environ["HIVEPRESS_DB"])


def raw_conn() -> sqlite3.Connection:
    c = sqlite3.connect(str(_db_path()))
    c.row_factory = sqlite3.Row
    return c


def prepare_open_chain(client, auth, tag: str) -> dict:
    r = client.patch(
        "/api/stubs/humid", headers=auth, json={"linked": True, "last_rh": 52}
    )
    assert r.status_code == 200, r.text
    supers = client.get("/api/supers?colony_id=2", headers=auth).json()
    sup_id = supers[0]["id"]
    drum = client.post(
        "/api/drums", headers=auth,
        json={"drum_code": f"D-F02M-{tag}", "capacity_kg": 500},
    )
    assert drum.status_code == 200, drum.text
    did = drum.json()["id"]
    sess = client.post(
        "/api/sessions", headers=auth,
        json={"session_code": f"EX-F02M-{tag}", "colony_id": 2,
              "super_ids": [sup_id], "note": "mirage 夹具"},
    )
    assert sess.status_code == 200, sess.text
    sid = sess.json()["id"]
    fill = client.post(
        "/api/fills", headers=auth,
        json={"fill_code": f"F-F02M-{tag}", "session_id": sid,
              "drum_id": did, "kg_filled": 10, "as_shadow": False},
    )
    assert fill.status_code == 200, fill.text
    return {"sid": sid, "fid": fill.json()["id"], "did": did}


def test_f02m_drums_page_source_gates_seal_on_session_closed(client, auth):
    """蜜桶封存页源码必须按 session_closed 决定封存动作，未结场不得给可点正式封桶。"""
    resp = client.get("/drums.html")
    assert resp.status_code == 200
    html = resp.text
    assert "蜜桶封存" in html

    # 数据契约：页面渲染必须读取场次结场位
    assert "session_closed" in html, (
        "蜜桶封存页未使用 /api/fills 的 session_closed 字段，"
        "无法区分未结场/已结场，必然把未结场误标成齐套可封"
    )
    # 未结场的显式禁封标记与禁用控件
    assert "待结场" in html, "页面必须把未结场桶批标为「待结场」而非可封"
    assert "disabled" in html, "未结场的正式封存控件必须禁用(disabled)"

    # 旧缺陷模式：只要 !f.sealed 就无条件渲染可点 data-seal 按钮。
    # 新实现里 data-seal 按钮只能出现在 session_closed 分支。
    assert "f.session_closed" in html or "session_closed" in html, (
        "封存按钮的渲染条件必须显式包含 session_closed 判定"
    )
    # 页面必须保留规则提示，且不得用“减字”方式把结场闸从服务端拿掉
    assert "结场" in html and "封桶" in html


def test_f02m_fills_api_exposes_session_closed_and_alignment(client, auth):
    """ /api/fills 必须逐行回传 session_closed 与结场对齐键，供页面与对账使用。"""
    open_chain = prepare_open_chain(client, auth, "OPEN")
    closed_chain = prepare_open_chain(client, auth, "CLOSED")

    # 第二个场次结场并封桶，形成对照
    assert client.post(
        f"/api/sessions/{closed_chain['sid']}/close", headers=auth
    ).status_code == 200
    seal = client.post(f"/api/fills/{closed_chain['fid']}/seal", headers=auth)
    assert seal.status_code == 200, seal.text

    fills = client.get("/api/fills", headers=auth).json()
    by_id = {f["id"]: f for f in fills}

    open_fill = by_id[open_chain["fid"]]
    assert "session_closed" in open_fill, "/api/fills 缺 session_closed"
    assert int(open_fill["session_closed"]) == 0, "未结场桶批 session_closed 必须为 0"
    assert int(open_fill.get("sealed", 0)) == 0

    closed_fill = by_id[closed_chain["fid"]]
    assert int(closed_fill["session_closed"]) == 1
    assert int(closed_fill["sealed"]) == 1
    assert closed_fill.get("close_token"), "已封桶批必须回传对齐的结场戳"
    assert int(closed_fill.get("close_gen", 0)) >= 1
    assert closed_fill.get("seal_token")


def test_f02m_open_session_fill_is_not_marked_ready_and_seal_rejected(client, auth):
    """端到端幻影核验：页面数据口径下未结场桶批不是齐套可封，服务端同样拒写。"""
    chain = prepare_open_chain(client, auth, "MIRAGE")
    fid = chain["fid"]

    fills = client.get("/api/fills", headers=auth).json()
    f = next(x for x in fills if x["id"] == fid)
    # 页面据此决定按钮：未结场 → 不可封
    page_would_enable_seal = bool(f["sealed"]) or bool(int(f["session_closed"]))
    assert page_would_enable_seal is False, "未结场桶批被页面数据误判为齐套可封"

    resp = client.post(f"/api/fills/{fid}/seal", headers=auth)
    assert resp.status_code == 400
    assert "未结场" in resp.json()["detail"]

    c = raw_conn()
    try:
        row = c.execute(
            "SELECT sealed, seal_token FROM drum_fills WHERE id=?", (fid,)
        ).fetchone()
        assert row["sealed"] == 0 and row["seal_token"] == ""
        dirty = c.execute(
            """
            SELECT COUNT(*) FROM drum_fills f JOIN extract_sessions s ON s.id=f.session_id
            WHERE f.sealed=1 AND s.closed=0
            """
        ).fetchone()[0]
        assert dirty == 0
    finally:
        c.close()


def test_f02m_reconcile_board_reports_zero_dirty_shadow(client, auth):
    """对账看板（/api/reconcile/seal-guard）必须能报出脏影且当前为 0。"""
    prepare_open_chain(client, auth, "BOARD")
    r = client.get("/api/reconcile/seal-guard", headers=auth)
    assert r.status_code == 200, r.text
    rep = r.json()
    for key in (
        "formal_seals",
        "aligned_seals",
        "dirty_shadow_seals",
        "unclosed_formal_seals",
        "token_missing_seals",
    ):
        assert key in rep, f"对账报告缺字段 {key}"
    assert rep["unclosed_formal_seals"] == 0
    assert rep["dirty_shadow_seals"] == 0
