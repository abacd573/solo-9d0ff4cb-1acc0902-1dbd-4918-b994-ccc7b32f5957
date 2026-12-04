#!/usr/bin/env python3
"""试跑收尾专项核对：正常排空（网页式停止）与 5s 排空超时两条路径。

直接使用真实 TestRunner（真实 UDP 线程），覆盖本次修复的验收点：

   case-stop   拥塞负载积压到队列深处时调用 request_stop()（等价网页“停止”按钮）：
              - 立即进入 stopping，收尾面板数据（drain 快照）可轮询到；
              - 收尾期间再 start() 必须被拒绝（结果出来前不能开下一轮）；
              - 最终 drained=True、unsent=0、账目恒等闭合、无出队漏发。

  case-timeout 大积压样例（samples/profiles.json::drain_timeout）自然跑到时长结束：
              - 轮询必须观测到 stopping + forwarding 倒计时与 receiving 阶段；
              - 5s 到期 outcome=timeout，停止转发，unsent>=50 且
                arrivals-dropped-forwarded == unsent（队列剩余+出队中止）；
              - verdict 不得为 ok / “验证通过”；
              - 落盘 data/runs 下的 JSON 同样标明 drained=false。

  case-next    超时轮结束后（结果已出）立即开新一轮轻载：必须成功且干净排空，
              证明“结果出来前不能开下一轮”的锁在结果落定后正常释放。

输出 JSON 报告 reports/drain-finalize-result.json；任一断言失败退出码非 0。
"""

from __future__ import annotations

import json
import sys
import time
from datetime import datetime
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

from app.runner import DRAIN_LIMIT_S, RECEIVE_GRACE_S, TestRunner  # noqa: E402

REPORT_JSON = ROOT / "reports" / "drain-finalize-result.json"
RUN_DATA_DIR = ROOT / "reports" / "runs-drain-check"

STOP_PARAMS = {
    "rate_pps": 300, "packet_size": 1000, "duration_s": 30,
    "egress_mbps": 1.0, "queue_capacity": 100, "mark_threshold": 20,
    "ecn_enabled": True, "block_feedback": False,
    "control_interval_s": 0.5, "decrease_factor": 0.6, "recovery_factor": 1.12,
}
TIMEOUT_PARAMS = {
    "rate_pps": 1000, "packet_size": 1000, "duration_s": 4,
    "egress_mbps": 1.0, "queue_capacity": 5000, "mark_threshold": 50,
    "ecn_enabled": True, "block_feedback": False,
    "control_interval_s": 0.5, "decrease_factor": 0.6, "recovery_factor": 1.12,
}
LIGHT_PARAMS = {
    "rate_pps": 40, "packet_size": 512, "duration_s": 2,
    "egress_mbps": 2.0, "queue_capacity": 100, "mark_threshold": 20,
    "ecn_enabled": True, "block_feedback": False,
}


class CheckReport:
    def __init__(self) -> None:
        self.checks: list[dict] = []
        self.cases: list[dict] = []

    def check(self, case: str, name: str, ok: bool, detail: str = "") -> bool:
        self.checks.append({"case": case, "check": name, "pass": bool(ok), "detail": str(detail)})
        print(f"    [{'PASS' if ok else 'FAIL'}] {name} — {detail}")
        return bool(ok)


def poll_terminal(runner: TestRunner, timeout: float = 40.0,
                  on_sample=None) -> dict:
    """轮询 current 直到终态；on_sample(cur) 可记录收尾进度。"""
    deadline = time.monotonic() + timeout
    last_status = None
    while time.monotonic() < deadline:
        cur = runner.get_current()
        if cur is not None and on_sample is not None:
            on_sample(cur)
        if cur is not None and cur["status"] in ("done", "stopped", "error") and cur.get("final"):
            return cur
        if cur is not None and cur["status"] != last_status:
            print(f"    … status={cur['status']} drain.phase={(cur.get('drain') or {}).get('phase')}")
            last_status = cur["status"]
        time.sleep(0.1)
    raise TimeoutError("等待试跑终态超时")


def identity_residual(f: dict) -> int:
    q = f.get("queue") or {}
    return (q.get("arrivals", 0) - q.get("dropped", 0)
            - q.get("forwarded", 0) - q.get("qlen", 0))


def main() -> int:
    print("=" * 72)
    print("试跑收尾专项核对：正常排空（停止） + 5s 超时未排空 + 下一轮开锁")
    print(f"时间: {datetime.now().isoformat(timespec='seconds')}")
    print(f"常量: DRAIN_LIMIT_S={DRAIN_LIMIT_S}, RECEIVE_GRACE_S={RECEIVE_GRACE_S}")
    print("=" * 72)

    rep = CheckReport()
    runner = TestRunner(data_dir=str(RUN_DATA_DIR))

    # ------------------------------------------------------------------
    # Case 1：网页式停止 -> 正常排空
    # ------------------------------------------------------------------
    case = "case-stop-drain"
    print(f"\n=== {case}: 积压中调用 /api 等价的 request_stop() ===")
    runner.start(STOP_PARAMS)

    t0 = time.monotonic()
    reached = False
    while time.monotonic() - t0 < 8:
        cur = runner.get_current()
        q = (cur or {}).get("queue") or {}
        if cur and cur["status"] == "running" and q.get("qlen", 0) >= 50:
            reached = True
            break
        time.sleep(0.05)
    rep.check(case, "停止前已形成队列积压(qlen>=50)", reached,
              f"qlen={((runner.get_current() or {}).get('queue') or {}).get('qlen')}")

    stop_resp = runner.request_stop()
    rep.check(case, "request_stop 立即返回 stopping",
              stop_resp["status"] == "stopping", f"status={stop_resp['status']}")

    # 结果出来前再开一轮必须被守卫拒绝
    rejected = False
    reject_detail = ""
    try:
        runner.start(LIGHT_PARAMS)
        reject_detail = "start() 未抛异常"
    except RuntimeError as exc:
        rejected = True
        reject_detail = str(exc)
    rep.check(case, "收尾中开启新一轮被拒绝(409 语义)", rejected, reject_detail)

    obs = {"stopping": 0, "phases": set(), "recv_phase": 0}

    def sample_stop(cur):
        if cur["status"] == "stopping":
            obs["stopping"] += 1
        d = cur.get("drain") or {}
        if d.get("phase"):
            obs["phases"].add(d["phase"])
        if d.get("phase") == "receiving":
            obs["recv_phase"] += 1

    final1 = poll_terminal(runner, timeout=30, on_sample=sample_stop)
    f1 = final1["final"]
    print(f"    终态 status={final1['status']} drained={f1['drained']} "
          f"unsent={f1['unsent_packets']} summary={f1['summary']}")
    print(f"    观测到收尾快照: stopping 轮询 {obs['stopping']} 次, phases={sorted(obs['phases'])}")

    ok1 = True
    ok1 = rep.check(case, "终态为 stopped(用户提前停止)", final1["status"] == "stopped",
                    f"status={final1['status']}") and ok1
    ok1 = rep.check(case, "网页可观测 stopping 状态", obs["stopping"] > 0,
                    f"stopping 快照数={obs['stopping']}") and ok1
    ok1 = rep.check(case, "观测到 receiving 接收窗口阶段", obs["recv_phase"] > 0,
                    f"receiving 快照数={obs['recv_phase']}") and ok1
    ok1 = rep.check(case, "正常排空 drained=True", f1.get("drained") is True,
                    f"drain={f1.get('drain')}") and ok1
    ok1 = rep.check(case, "未发包数为 0", f1.get("unsent_packets") == 0,
                    f"unsent={f1.get('unsent_packets')}") and ok1
    gap1 = identity_residual(f1)
    ok1 = rep.check(case, "账目闭合 arrivals=dropped+forwarded+qlen", gap1 == 0,
                    f"residual={gap1}, queue={f1['queue']}") and ok1
    ok1 = rep.check(case, "接收数=转发数(无在途丢失)",
                    f1.get("recv") == f1["queue"].get("forwarded"),
                    f"recv={f1.get('recv')} forwarded={f1['queue'].get('forwarded')}") and ok1
    rep.cases.append({"id": case, "passed": ok1, "final": f1, "observed": {
        "stopping_samples": obs["stopping"], "phases": sorted(obs["phases"])}})

    # ------------------------------------------------------------------
    # Case 2：真实 5s 排空超时
    # ------------------------------------------------------------------
    case = "case-timeout"
    print(f"\n=== {case}: 大积压自然结束，5s 排空限时到期 ===")
    runner.start(TIMEOUT_PARAMS)
    obs2 = {"forward_samples": 0, "receiving_samples": 0, "remaining": [],
            "saw_stopping": False, "queued_max": 0}

    def sample_timeout(cur):
        if cur["status"] == "stopping":
            obs2["saw_stopping"] = True
        d = cur.get("drain") or {}
        if d.get("phase") == "forwarding":
            obs2["forward_samples"] += 1
            obs2["remaining"].append(d.get("remaining_s"))
            obs2["queued_max"] = max(obs2["queued_max"], d.get("queued", 0))
        if d.get("phase") == "receiving":
            obs2["receiving_samples"] += 1

    final2 = poll_terminal(runner, timeout=40, on_sample=sample_timeout)
    f2 = final2["final"]
    d2 = f2.get("drain") or {}
    q2 = f2.get("queue") or {}
    print(f"    终态 status={final2['status']} drained={f2['drained']} "
          f"unsent={f2['unsent_packets']} outcome={d2.get('outcome')}")
    print(f"    收尾观测: forwarding 样本 {obs2['forward_samples']} 个, "
          f"remaining 范围 {min(obs2['remaining']) if obs2['remaining'] else '-'}.."
          f"{max(obs2['remaining']) if obs2['remaining'] else '-'}, "
          f"排队峰值观测 {obs2['queued_max']}, receiving 样本 {obs2['receiving_samples']} 个")
    print(f"    结论: level={final2['verdict']['level']} title={final2['verdict']['title']}")

    ok2 = True
    ok2 = rep.check(case, "终态为 done(时长自然结束)", final2["status"] == "done",
                    f"status={final2['status']}") and ok2
    ok2 = rep.check(case, "轮询观测到 stopping 收尾状态", obs2["saw_stopping"],
                    f"saw_stopping={obs2['saw_stopping']}") and ok2
    ok2 = rep.check(case, "观测到 forwarding 倒计时(≥10 个采样)",
                    obs2["forward_samples"] >= 10,
                    f"forwarding 样本数={obs2['forward_samples']}") and ok2
    countdown_ok = bool(obs2["remaining"]) and max(obs2["remaining"]) >= 4.0 and min(obs2["remaining"]) <= 0.5
    ok2 = rep.check(case, "倒计时从 ~5s 走到 ~0s", countdown_ok,
                    f"remaining min/max={min(obs2['remaining']) if obs2['remaining'] else None}/"
                    f"{max(obs2['remaining']) if obs2['remaining'] else None}") and ok2
    ok2 = rep.check(case, "观测到 receiving 接收窗口阶段", obs2["receiving_samples"] > 0,
                    f"receiving 样本数={obs2['receiving_samples']}") and ok2
    ok2 = rep.check(case, "drained=False 且 outcome=timeout",
                    f2.get("drained") is False and d2.get("outcome") == "timeout",
                    f"drained={f2.get('drained')} outcome={d2.get('outcome')}") and ok2
    ok2 = rep.check(case, "排空限时确为 5s / 接收窗口 1s",
                    f2.get("drain_limit_s") == DRAIN_LIMIT_S and f2.get("receive_grace_s") == RECEIVE_GRACE_S,
                    f"limit={f2.get('drain_limit_s')} grace={f2.get('receive_grace_s')}") and ok2
    ok2 = rep.check(case, "未发包数单列且 ≥50", f2.get("unsent_packets", 0) >= 50,
                    f"unsent={f2.get('unsent_packets')}") and ok2
    closure = (q2.get("arrivals", 0) - q2.get("dropped", 0) - q2.get("forwarded", 0))
    ok2 = rep.check(case, "未发账目恒等: arrivals-dropped-forwarded == unsent",
                    closure == f2.get("unsent_packets"),
                    f"left={closure} unsent={f2.get('unsent_packets')} "
                    f"(qlen={q2.get('qlen')}+abandoned={d2.get('abandoned')})") and ok2
    ok2 = rep.check(case, "unsent = 队列剩余 + 出队中止",
                    f2.get("unsent_packets") == q2.get("qlen", 0) + d2.get("abandoned", 0),
                    f"unsent={f2.get('unsent_packets')} qlen={q2.get('qlen')} "
                    f"abandoned={d2.get('abandoned')}") and ok2
    verdict_pass = final2.get("verdict") and final2["verdict"].get("level") != "ok" \
        and not str(final2["verdict"].get("title", "")).startswith("验证通过")
    ok2 = rep.check(case, "超时结论不是“验证通过”(level!=ok)", verdict_pass,
                    f"level={final2['verdict'].get('level')} title={final2['verdict'].get('title')}") and ok2
    # 落盘报告核对
    run_json = RUN_DATA_DIR / f"{final2['run_id']}.json"
    persisted_ok = False
    persist_detail = f"文件不存在: {run_json}"
    if run_json.exists():
        try:
            obj = json.loads(run_json.read_text(encoding="utf-8"))
            pd = (obj.get("final") or {}).get("drain") or {}
            persisted_ok = (obj.get("final", {}).get("drained") is False
                            and pd.get("outcome") == "timeout"
                            and (obj.get("verdict") or {}).get("level") != "ok")
            persist_detail = f"{run_json.name}: drained={obj.get('final',{}).get('drained')} " \
                             f"outcome={pd.get('outcome')} verdict={ (obj.get('verdict') or {}).get('level')}"
        except (OSError, json.JSONDecodeError) as exc:
            persist_detail = f"读取落盘 JSON 失败: {exc}"
    ok2 = rep.check(case, "落盘 JSON 同样标明未排空且非通过", persisted_ok, persist_detail) and ok2
    hist = runner.get_history()
    hist_hit = any(h["run_id"] == final2["run_id"] and (h.get("final") or {}).get("drained") is False
                   for h in hist)
    ok2 = rep.check(case, "历史摘要携带 drain 标记", hist_hit,
                    f"history={len(hist)} 条, 命中={hist_hit}") and ok2
    rep.cases.append({"id": case, "passed": ok2, "final": f2,
                      "observed": {k: v for k, v in obs2.items() if k != "remaining"} |
                      {"remaining_min": min(obs2["remaining"]) if obs2["remaining"] else None,
                       "remaining_max": max(obs2["remaining"]) if obs2["remaining"] else None}})

    # ------------------------------------------------------------------
    # Case 3：结果出来后开新一轮（轻载），应成功且干净排空
    # ------------------------------------------------------------------
    case = "case-next-round"
    print(f"\n=== {case}: 超时轮结束后开启新一轮轻载 ===")
    r3 = runner.start(LIGHT_PARAMS)
    rep.check(case, "终态后新一轮启动 201 语义", r3["status"] in ("starting", "running"),
              f"run_id={r3['run_id']} status={r3['status']}")
    final3 = poll_terminal(runner, timeout=30)
    f3 = final3["final"]
    gap3 = identity_residual(f3)
    ok3 = True
    ok3 = rep.check(case, "新一轮正常完成", final3["status"] == "done",
                    f"status={final3['status']}") and ok3
    ok3 = rep.check(case, "新一轮干净排空", f3.get("drained") is True and f3.get("unsent_packets") == 0,
                    f"drained={f3.get('drained')} unsent={f3.get('unsent_packets')}") and ok3
    ok3 = rep.check(case, "新一轮账目闭合", gap3 == 0, f"residual={gap3}") and ok3
    rep.cases.append({"id": case, "passed": ok3, "final": f3})

    # ------------------------------------------------------------------
    # 报告
    # ------------------------------------------------------------------
    total = len(rep.checks)
    passed = sum(1 for ch in rep.checks if ch["pass"])
    cases_ok = all(c["passed"] for c in rep.cases)
    all_ok = passed == total and cases_ok
    payload = {
        "generated_at": datetime.now().isoformat(timespec="seconds"),
        "constants": {"drain_limit_s": DRAIN_LIMIT_S, "receive_grace_s": RECEIVE_GRACE_S},
        "all_passed": all_ok,
        "checks_total": total,
        "checks_passed": passed,
        "cases": rep.cases,
        "checks": rep.checks,
    }
    REPORT_JSON.parent.mkdir(parents=True, exist_ok=True)
    REPORT_JSON.write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8")

    print("\n" + "=" * 72)
    print(f"收尾专项断言 {passed}/{total} 通过；用例 "
          f"{sum(1 for c in rep.cases if c['passed'])}/{len(rep.cases)} 通过")
    print("结论:", "全部通过 ✅" if all_ok else "存在失败 ❌")
    print(f"JSON 报告: {REPORT_JSON}")
    print("=" * 72)
    return 0 if all_ok else 1


if __name__ == "__main__":
    sys.exit(main())
