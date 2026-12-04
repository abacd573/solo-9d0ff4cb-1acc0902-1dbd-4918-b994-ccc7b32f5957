#!/usr/bin/env python3
"""对已启动的 Flask 服务做“试跑收尾”真实 HTTP 验证（TCP 回环 + JSON 轮询）。

前置：先启动服务，例如
    PYTHONPATH=<flask-site> python3 -m app.server
或在容器内 docker compose up。

用法：
    python3 scripts/http_drain_check.py [BASE_URL]
默认 BASE_URL=http://127.0.0.1:8000

覆盖（与网页按钮/轮询走同一套 API 与数据契约）：
  A. 积压中 POST /api/runs/stop（等价网页“■ 停止”）：轮询到 stopping 收尾进度，
     停止后立刻 POST /api/runs 必须 409；最终 drained=true、unsent=0、账目闭合。
  B. 大积压样例自然结束：轮询观测 drain.phase=forwarding 倒计时与 receiving；
     5s 超时后最终 drained=false、unsent>0、verdict 非通过；收尾中开新一轮 409。
  C. 结果出来后 POST 轻载新一轮：201 且干净排空（开始按钮解锁的后端等价保证）。
"""

from __future__ import annotations

import json
import sys
import time
import urllib.error
import urllib.request

BASE = sys.argv[1] if len(sys.argv) > 1 else "http://127.0.0.1:8000"

STOP_PARAMS = {
    "rate_pps": 300, "packet_size": 1000, "duration_s": 30,
    "egress_mbps": 1.0, "queue_capacity": 100, "mark_threshold": 20,
    "ecn_enabled": True, "block_feedback": False,
}
TIMEOUT_PARAMS = {
    "rate_pps": 1000, "packet_size": 1000, "duration_s": 4,
    "egress_mbps": 1.0, "queue_capacity": 5000, "mark_threshold": 50,
    "ecn_enabled": True, "block_feedback": False,
}
LIGHT_PARAMS = {
    "rate_pps": 40, "packet_size": 512, "duration_s": 2,
    "egress_mbps": 2.0, "queue_capacity": 100, "mark_threshold": 20,
    "ecn_enabled": True, "block_feedback": False,
}


def call(method: str, path: str, body: dict | None = None):
    data = json.dumps(body).encode("utf-8") if body is not None else None
    req = urllib.request.Request(
        BASE + path, data=data, method=method,
        headers={"Content-Type": "application/json"},
    )
    try:
        with urllib.request.urlopen(req, timeout=10) as resp:
            return resp.status, json.loads(resp.read().decode("utf-8"))
    except urllib.error.HTTPError as exc:
        return exc.code, json.loads(exc.read().decode("utf-8"))


def current():
    _st, c = call("GET", "/api/runs/current")
    return c.get("run")


def wait_terminal(timeout: float = 45.0, observe=None):
    deadline = time.time() + timeout
    while time.time() < deadline:
        run = current()
        if run is None:
            raise AssertionError("current run 为空")
        if observe:
            observe(run)
        if run["status"] in ("done", "stopped", "error") and run.get("final"):
            return run
        time.sleep(0.15)
    raise AssertionError("等待终态超时")


def check(name: str, ok: bool, detail: str = "") -> bool:
    print(f"    [{'PASS' if ok else 'FAIL'}] {name} — {detail}")
    if not ok:
        raise AssertionError(f"{name}: {detail}")
    return True


def case_stop() -> None:
    print("\n[A-网页停止] 启动 30s 拥塞轮，积压到 qlen>=50 后 POST /api/runs/stop …")
    st, resp = call("POST", "/api/runs", {"params": STOP_PARAMS})
    assert st == 201, (st, resp)
    print(f"    已启动 {resp['run_id']}")

    deadline = time.time() + 8
    while time.time() < deadline:
        run = current()
        q = (run or {}).get("queue") or {}
        if run and run["status"] == "running" and q.get("qlen", 0) >= 50:
            break
        time.sleep(0.1)
    else:
        raise AssertionError("等待队列积压超时")

    st, stop_resp = call("POST", "/api/runs/stop", {})
    check("停止接口 200 且立即 stopping", st == 200 and stop_resp["status"] == "stopping",
          f"status={stop_resp.get('status')}")

    # 结果出来前开下一轮 -> 409（网页按钮已禁用，这里验证后端守卫）
    st, conflict = call("POST", "/api/runs", {"params": LIGHT_PARAMS})
    check("收尾中启动新一轮返回 409", st == 409, f"http={st} body={conflict}")

    seen = {"stopping": 0, "receiving": 0, "forwarding": 0}

    def obs(run):
        if run["status"] == "stopping":
            seen["stopping"] += 1
        phase = (run.get("drain") or {}).get("phase")
        if phase in seen:
            seen[phase] += 1

    run = wait_terminal(observe=obs)
    f = run["final"]
    q = f["queue"]
    print(f"    终态 {run['status']}: {f['summary']}")
    print(f"    收尾观测计数: {seen}")
    check("终态 stopped", run["status"] == "stopped", run["status"])
    check("轮询捕获 stopping 收尾进度", seen["stopping"] > 0, str(seen))
    check("捕获 receiving 接收窗口", seen["receiving"] > 0, str(seen))
    check("正常排空 drained=true", f.get("drained") is True, str(f.get("drain")))
    check("未发包 0", f.get("unsent_packets") == 0, str(f.get("unsent_packets")))
    gap = q["arrivals"] - q["dropped"] - q["forwarded"] - q["qlen"]
    check("账目闭合 gap=0", gap == 0, f"gap={gap} q={q}")
    check("结论横幅携带排空行", any("收尾核对" in line for line in run["verdict"]["lines"]),
          run["verdict"]["title"])


def case_timeout() -> None:
    print("\n[B-排空超时] 启动大积压轮（4s 发送 + 真实 5s 排空限时）…")
    st, resp = call("POST", "/api/runs", {"params": TIMEOUT_PARAMS})
    assert st == 201, (st, resp)
    print(f"    已启动 {resp['run_id']}，轮询收尾倒计时 …")

    obs = {"forward": 0, "receiving": 0, "remaining": [], "stopping": False}
    conflict_checked = False

    def observe(run):
        if run["status"] == "stopping":
            obs["stopping"] = True
            d = run.get("drain") or {}
            if d.get("phase") == "forwarding":
                obs["forward"] += 1
                obs["remaining"].append(d.get("remaining_s"))
                # 收尾进行中尝试开新一轮：应 409（只在第一次进入 forwarding 时试）
                nonlocal conflict_checked
                if not conflict_checked and obs["forward"] >= 3:
                    conflict_checked = True
                    stc, rc = call("POST", "/api/runs", {"params": LIGHT_PARAMS})
                    check("超时收尾中启动新一轮返回 409", stc == 409, f"http={stc}")
            if d.get("phase") == "receiving":
                obs["receiving"] += 1

    run = wait_terminal(timeout=45, observe=observe)
    f = run["final"]
    d = f.get("drain") or {}
    q = f["queue"]
    print(f"    终态 {run['status']}: {f['summary']}")
    print(f"    进度观测: forwarding={obs['forward']} receiving={obs['receiving']} "
          f"remaining={min(obs['remaining']) if obs['remaining'] else '-'}.."
          f"{max(obs['remaining']) if obs['remaining'] else '-'}")
    print(f"    结论: [{run['verdict']['level']}] {run['verdict']['title']}")

    check("捕获 stopping", obs["stopping"], f"stopping={obs['stopping']}")
    check("forwarding 倒计时采样 ≥10", obs["forward"] >= 10, str(obs["forward"]))
    check("倒计时覆盖 ~5s→~0",
          bool(obs["remaining"]) and max(obs["remaining"]) >= 4.0 and min(obs["remaining"]) <= 0.5,
          str((min(obs["remaining"]) if obs["remaining"] else None,
               max(obs["remaining"]) if obs["remaining"] else None)))
    check("捕获 receiving 阶段", obs["receiving"] > 0, str(obs["receiving"]))
    check("drained=false / outcome=timeout",
          f.get("drained") is False and d.get("outcome") == "timeout", str(d))
    check("未发包数 ≥50 且账目闭合",
          f.get("unsent_packets", 0) >= 50
          and q["arrivals"] - q["dropped"] - q["forwarded"] == f["unsent_packets"],
          f"unsent={f.get('unsent_packets')} q={q}")
    check("结论不是验证通过",
          run["verdict"]["level"] != "ok" and not run["verdict"]["title"].startswith("验证通过"),
          f"level={run['verdict']['level']} title={run['verdict']['title']}")

    # 单轮详情 API 也应带 drain 标记
    st, detail = call("GET", f"/api/runs/{run['run_id']}")
    check("GET /api/runs/<id> 200 且带 drain",
          st == 200 and (detail.get("run") or {}).get("final", {}).get("drain"),
          f"http={st}")


def case_next_round() -> None:
    print("\n[C-下一轮] 结果已出，启动轻载新一轮 …")
    st, resp = call("POST", "/api/runs", {"params": LIGHT_PARAMS})
    check("结果出来后新一轮启动 201", st == 201, f"http={st} body={resp}")
    run = wait_terminal(timeout=30)
    f = run["final"]
    gap = f["queue"]["arrivals"] - f["queue"]["dropped"] - f["queue"]["forwarded"] - f["queue"]["qlen"]
    check("新一轮 done 且干净排空",
          run["status"] == "done" and f.get("drained") is True and f.get("unsent_packets") == 0,
          f"status={run['status']} drained={f.get('drained')}")
    check("新一轮账目闭合", gap == 0, f"gap={gap}")
    print(f"    新一轮 {run['run_id']}: {f['summary']}")


def main() -> int:
    st, health = call("GET", "/api/health")
    assert st == 200 and health.get("ok") is True, (st, health)
    print(f"[health] {health} @ {BASE}")
    case_stop()
    case_timeout()
    case_next_round()
    print("\n真实 HTTP 收尾三场景（停止排空 / 超时不通过 / 下一轮开锁）全部通过 ✅")
    return 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except AssertionError as exc:
        print(f"\nHTTP 收尾核对失败 ❌: {exc}", file=sys.stderr)
        sys.exit(1)
