#!/usr/bin/env python3
"""hivepress-02 · race_hp_f02_seal

并发双请求压迫脚本：每一轮用屏障齐发两个请求——
  A) POST /api/sessions/{sid}/close  （结场戳）
  B) POST /api/fills/{fid}/seal      （正式封桶戳）

压迫目标：默认 128 轮（>110），即 128 组双请求 / 256 个并发写请求。

硬口径（任一不满足则退出码 1）：
  1. 正式封桶区不得出现 sealed=1 且场次 closed=0 的脏行；
  2. 每枚正式封桶戳必须与场次结场代次/结场戳双外键对齐（无令牌缺失/错位脏影）；
  3. 结场请求不得出现 5xx（共享连接事务撕裂即判失败）；
  4. 每场次至多一枚结场戳台账。

用法：
  python scripts/race_hp_f02_seal.py                 # 自动起临时库 + uvicorn，跑完即拆
  python scripts/race_hp_f02_seal.py --rounds 200
  python scripts/race_hp_f02_seal.py --base-url http://127.0.0.1:13040 --db /path/hivepress.db
"""
from __future__ import annotations

import argparse
import json
import os
import sqlite3
import subprocess
import sys
import tempfile
import threading
import time
import urllib.error
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
DEFAULT_PORT = 13141
DEFAULT_ROUNDS = 128  # 压迫目标 > 110


def log(msg: str) -> None:
    print(f"[race_hp_f02_seal] {msg}", flush=True)


class Client:
    """极薄 JSON HTTP 客户端（标准库，线程安全：每次请求独立 urllib 调用）。"""

    def __init__(self, base_url: str, token: str = ""):
        self.base_url = base_url.rstrip("/")
        self.token = token

    def request(self, method: str, path: str, body: dict | None = None,
                timeout: float = 15.0) -> tuple[int, dict | str]:
        url = f"{self.base_url}{path}"
        data = None
        headers = {"Content-Type": "application/json"}
        if self.token:
            headers["Authorization"] = f"Bearer {self.token}"
        if body is not None:
            data = json.dumps(body, ensure_ascii=False).encode("utf-8")
        req = urllib.request.Request(url, data=data, headers=headers, method=method)
        try:
            with urllib.request.urlopen(req, timeout=timeout) as resp:
                raw = resp.read().decode("utf-8")
                code = resp.status
        except urllib.error.HTTPError as e:
            raw = e.read().decode("utf-8", errors="replace")
            code = e.code
        except Exception as e:  # noqa: BLE001
            return 0, f"transport-error: {e!r}"
        try:
            return code, json.loads(raw) if raw else {}
        except json.JSONDecodeError:
            return code, raw


def wait_up(cli: Client, timeout: float = 40.0) -> bool:
    deadline = time.time() + timeout
    while time.time() < deadline:
        code, _ = cli.request("GET", "/api/meta", timeout=2)
        if code == 200:
            return True
        time.sleep(0.25)
    return False


def pick_python() -> str:
    venv_py = ROOT / ".venv" / "bin" / "python"
    if venv_py.is_file():
        return str(venv_py)
    return sys.executable


def spawn_server(db_path: Path, port: int, log_file) -> subprocess.Popen:
    env = dict(os.environ)
    env["HIVEPRESS_DB"] = str(db_path)
    env["PYTHONPATH"] = str(ROOT)
    py = pick_python()
    proc = subprocess.Popen(
        [py, "-m", "uvicorn", "app:app", "--host", "127.0.0.1", "--port", str(port)],
        cwd=str(ROOT),
        env=env,
        stdout=log_file,
        stderr=subprocess.STDOUT,
        text=True,
    )
    return proc


def db_integrity(db_path: Path) -> dict:
    c = sqlite3.connect(str(db_path))
    c.row_factory = sqlite3.Row
    try:
        cols_s = {r[1] for r in c.execute("PRAGMA table_info(extract_sessions)")}
        cols_f = {r[1] for r in c.execute("PRAGMA table_info(drum_fills)")}
        dirty = int(c.execute(
            """SELECT COUNT(*) FROM drum_fills f
               JOIN extract_sessions s ON s.id=f.session_id
               WHERE f.sealed=1 AND s.closed=0""").fetchone()[0])
        has_stamp_table = bool(c.execute(
            "SELECT COUNT(*) FROM sqlite_master WHERE type='table' AND name='session_close_stamps'"
        ).fetchone()[0])
        aligned = {"columns_present":
                   {"session": {"close_gen", "close_token"} <= cols_s,
                    "fill": {"close_gen", "close_token", "close_stamp_id"} <= cols_f},
                   "misaligned": None, "missing_token": None, "stamp_rows": 0}
        if aligned["columns_present"]["session"] and aligned["columns_present"]["fill"]:
            aligned["misaligned"] = int(c.execute(
                """SELECT COUNT(*) FROM drum_fills f JOIN extract_sessions s ON s.id=f.session_id
                   WHERE f.sealed=1 AND (
                     COALESCE(f.close_token,'')='' OR COALESCE(s.close_token,'')=''
                     OR f.close_token <> s.close_token OR f.close_gen <> s.close_gen)""").fetchone()[0])
            aligned["missing_token"] = int(c.execute(
                """SELECT COUNT(*) FROM drum_fills f JOIN extract_sessions s ON s.id=f.session_id
                   WHERE f.sealed=1 AND (COALESCE(f.close_token,'')='' OR COALESCE(s.close_token,'')='')"""
            ).fetchone()[0])
        if has_stamp_table:
            aligned["stamp_rows"] = int(
                c.execute("SELECT COUNT(*) FROM session_close_stamps").fetchone()[0])
        return {"dirty_unclosed_formal": dirty, "alignment": aligned}
    finally:
        c.close()


def run_pressure(base_url: str, rounds: int) -> tuple[dict, list[str]]:
    cli = Client(base_url)
    code, body = cli.request("POST", "/api/login",
                             {"login_name": "keeper", "password": "hive-demo"})
    if code != 200:
        raise RuntimeError(f"登录失败 {code}: {body}")
    token = body["token"]
    cli.token = token

    code, body = cli.request("PATCH", "/api/stubs/humid",
                             {"linked": True, "last_rh": 52})
    assert code == 200, body
    code, supers = cli.request("GET", "/api/supers?colony_id=2")
    assert code == 200 and supers, supers
    sup_id = supers[0]["id"]

    stats = {"close": {}, "seal": {}}
    errors: list[str] = []
    lock = threading.Lock()

    def one_round(i: int) -> None:
        tag = f"R{i:04d}"
        try:
            code, drum = cli.request("POST", "/api/drums",
                                     {"drum_code": f"D-RACE-{tag}", "capacity_kg": 1000})
            if code != 200:
                raise RuntimeError(f"drum {code} {drum}")
            did = drum["id"]
            code, sess = cli.request("POST", "/api/sessions", {
                "session_code": f"EX-RACE-{tag}", "colony_id": 2,
                "super_ids": [sup_id], "note": "race_hp_f02_seal"})
            if code != 200:
                raise RuntimeError(f"session {code} {sess}")
            sid = sess["id"]
            code, fill = cli.request("POST", "/api/fills", {
                "fill_code": f"F-RACE-{tag}", "session_id": sid,
                "drum_id": did, "kg_filled": 1.0, "as_shadow": False})
            if code != 200:
                raise RuntimeError(f"fill {code} {fill}")
            fid = fill["id"]

            barrier = threading.Barrier(2)

            def close_job():
                barrier.wait()
                return cli.request("POST", f"/api/sessions/{sid}/close")

            def seal_job():
                barrier.wait()
                return cli.request("POST", f"/api/fills/{fid}/seal")

            with ThreadPoolExecutor(max_workers=2) as ex:
                fc = ex.submit(close_job)
                fs = ex.submit(seal_job)
                cc, cb = fc.result()
                sc, sb = fs.result()
            with lock:
                stats["close"][cc] = stats["close"].get(cc, 0) + 1
                stats["seal"][sc] = stats["seal"].get(sc, 0) + 1
                if cc != 200:
                    errors.append(f"round {i} close {cc}: {str(cb)[:160]}")
                if sc not in (200, 400):
                    errors.append(f"round {i} seal {sc}: {str(sb)[:160]}")
        except Exception as e:  # noqa: BLE001
            with lock:
                errors.append(f"round {i} setup/runner: {e!r}")

    log(f"开始压迫：{rounds} 轮双请求（每轮 close+seal 屏障齐发，共 {rounds*2} 个请求）")
    t0 = time.time()
    for i in range(1, rounds + 1):
        one_round(i)
        if i % 20 == 0:
            log(f"  已完成 {i}/{rounds} 轮 · close={stats['close']} seal={stats['seal']}")
    log(f"压迫完成，用时 {time.time()-t0:.1f}s · close 状态分布={stats['close']} · seal 状态分布={stats['seal']}")
    return stats, errors


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description="hivepress-02 结场/封桶并发双请求压迫")
    ap.add_argument("--rounds", type=int, default=DEFAULT_ROUNDS,
                    help=f"双请求轮数（默认 {DEFAULT_ROUNDS}，要求 >110）")
    ap.add_argument("--base-url", default="", help="已有服务地址；不给则自动起临时服务")
    ap.add_argument("--db", default="", help="服务对应的 SQLite 路径（配合 --base-url 做直连核验）")
    ap.add_argument("--port", type=int, default=DEFAULT_PORT)
    args = ap.parse_args(argv)

    if args.rounds <= 110:
        log(f"⚠ 压迫目标 {args.rounds} 不大于 110，按工单要求自动提升到 {DEFAULT_ROUNDS}")
        args.rounds = DEFAULT_ROUNDS

    server: subprocess.Popen | None = None
    db_path: Path | None = None
    log_f = None
    log_path: Path | None = None
    if args.base_url:
        base_url = args.base_url
        db_path = Path(args.db) if args.db else None
        cli = Client(base_url)
        if not wait_up(cli):
            log(f"无法连接已有服务 {base_url}")
            return 2
    else:
        tmp = Path(tempfile.mkdtemp(prefix="hpf02_race_"))
        db_path = tmp / "race.db"
        log_path = tmp / "server.log"
        log_f = open(log_path, "w", encoding="utf-8")
        base_url = f"http://127.0.0.1:{args.port}"
        log(f"自动起服务：db={db_path} log={log_path} base={base_url} python={pick_python()}")
        server = spawn_server(db_path, args.port, log_f)
        cli = Client(base_url)
        if not wait_up(cli):
            log_f.flush()
            tail = log_path.read_text(encoding="utf-8", errors="replace")[-2000:] if log_path else ""
            log(f"服务启动失败:\n{tail}")
            server.terminate()
            log_f.close()
            return 2

    failed = False
    try:
        stats, errors = run_pressure(base_url, args.rounds)

        # 对账接口（修复后提供；旧服务无此端点时记为缺陷）
        # 用带 token 的客户端重新登录后取对账报告
        login_code, login_body = cli.request("POST", "/api/login",
                                             {"login_name": "keeper", "password": "hive-demo"})
        if login_code == 200:
            cli.token = login_body["token"]
            gc, guard = cli.request("GET", "/api/reconcile/seal-guard")
            log(f"对账看板 /api/reconcile/seal-guard -> {gc}: {json.dumps(guard, ensure_ascii=False)[:400]}")
            if gc != 200:
                errors.append(f"对账接口不可用: {gc} {str(guard)[:200]}")
                failed = True

        integrity = db_integrity(db_path) if db_path and db_path.is_file() else None
        if integrity is not None:
            log(f"直连库核验: {json.dumps(integrity, ensure_ascii=False)}")
            if integrity["dirty_unclosed_formal"] != 0:
                failed = True
                log("✗ 发现未结场正式封桶脏行")
            al = integrity["alignment"]
            if not al["columns_present"]["session"] or not al["columns_present"]["fill"]:
                failed = True
                log("✗ 缺结场代次/封桶对齐外键列（甲路线双外键未落地）")
            elif al["misaligned"] is not None and al["misaligned"] != 0:
                failed = True
                log(f"✗ 发现结场/封桶错位脏影 {al['misaligned']} 行")
            if al["missing_token"] is not None and al["missing_token"] != 0:
                failed = True
                log(f"✗ 正式封桶缺结场令牌 {al['missing_token']} 行")
            if al["stamp_rows"] != args.rounds:
                failed = True
                log(f"✗ 结场戳台账行数 {al['stamp_rows']} != 轮数 {args.rounds}")
        else:
            log("未提供可直连 DB（--db 或自起服务），跳过直连核验，仅以接口为准")

        five_hundred = {c: n for c, n in stats["close"].items() if c >= 500}
        if five_hundred or any("500" in e for e in errors):
            failed = True
            log(f"✗ 结场/封桶出现 5xx 事务撕裂: close5xx={five_hundred}")
        if errors:
            failed = True
            log(f"✗ 压迫过程记录 {len(errors)} 条异常，前 10 条：")
            for e in errors[:10]:
                log("   - " + e)

        if failed:
            log("结论：FAIL —— 未结场禁正式封桶闸未守住（hivepress-02 红灯）")
            return 1
        log(f"结论：PASS —— {args.rounds} 轮并发双落戳下正式封桶区全空于未结场、"
            f"双外键全对齐、无 5xx（hivepress-02 绿灯）")
        return 0
    finally:
        if server is not None:
            server.terminate()
            try:
                server.wait(timeout=8)
            except subprocess.TimeoutExpired:
                server.kill()
        if log_f is not None:
            log_f.close()


if __name__ == "__main__":
    sys.exit(main())
