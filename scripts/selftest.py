#!/usr/bin/env python3
"""ECN UDP 出口试跑 —— 无头自测。

用真实的 TestRunner（真实 UDP 套接字 + 真实 ECN 位 + 真实队列线程）跑五组：

  A. congested-open  拥塞样例、回告畅通：断言 CE 到达接收端、回告持续、发端降速
  B. blocked          同一拥塞负载、屏蔽回告：断言发端 0 回告、0 降速、速率维持、持续丢包
  C. ecn-off          拥塞负载但关闭 ECN：断言 0 标记、0 CE、仍有尾丢
  D. light            轻载：断言无标记无丢包、报文正常到达
  E. drain-timeout    短时长+大积压+宽队列：5s 排空限时到期仍有包未发，
                      断言 drained=False、未发包数单列且账目闭合、结论不得为“验证通过”

每组（A-D）还额外断言收尾干净排空、``arrivals = dropped + forwarded + qlen`` 闭合
（旧实现会在 shutdown 时杀掉已出队节拍中的最后一包，产生 1 包账目缺口）。

结果打印到 stdout，并写入 JSON 报告（默认 reports/selftest-result.json）。
任一断言失败则进程退出码非 0。

用法：
    python3 scripts/selftest.py [--json reports/selftest-result.json] [--quick]
"""

from __future__ import annotations

import argparse
import json
import platform
import socket
import sys
import time
import traceback
from datetime import datetime
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

from app.config import load_profiles  # noqa: E402
from app.runner import TestRunner  # noqa: E402


class Report:
    def __init__(self) -> None:
        self.scenarios: list[dict] = []
        self.checks: list[dict] = []

    def check(self, scenario: str, name: str, ok: bool, detail: str = "") -> bool:
        item = {"scenario": scenario, "check": name, "pass": bool(ok), "detail": str(detail)}
        self.checks.append(item)
        flag = "PASS" if ok else "FAIL"
        print(f"    [{flag}] {name} — {detail}")
        return ok

    def scenario(self, item: dict) -> None:
        self.scenarios.append(item)


def profile_params(profile_id: str) -> dict:
    for p in load_profiles():
        if p["id"] == profile_id:
            return dict(p["params"])
    raise KeyError(profile_id)


def run_scenario(report: Report, sid: str, title: str, params: dict,
                 expect: dict, timeout: float = 60.0,
                 drain_expect: str = "drained") -> dict:
    print(f"\n=== 场景 {sid}: {title} ===")
    print(f"    参数: {json.dumps(params, ensure_ascii=False)}")
    runner = TestRunner(data_dir=str(ROOT / "reports" / "runs-selftest"))
    t_start = time.monotonic()
    try:
        runner.start(params)
        run = runner.wait_until_finished(timeout=timeout)
        elapsed = time.monotonic() - t_start
    except Exception as exc:  # noqa: BLE001
        report.check(sid, "scenario-run", False, f"异常: {type(exc).__name__}: {exc}\n{traceback.format_exc()}")
        item = {"id": sid, "title": title, "params": params, "error": str(exc), "passed": False}
        report.scenario(item)
        return item

    f = run.final or {}
    q = f.get("queue") or {}
    drain = f.get("drain") or {}
    c = {k: f.get(k) for k in (
        "sent", "recv", "recv_ce", "fb_sent", "fb_blocked", "fb_received",
        "fb_ce", "reductions", "recoveries", "tail_send_pps", "avg_send_pps",
        "target_pps_final", "initial_pps", "slowdown_ratio", "thread_errors",
    )}
    c["marks"] = q.get("marked", 0)
    c["drops"] = q.get("dropped", 0)
    c["qmax"] = q.get("max_depth", 0)
    c["qlen_end"] = q.get("qlen", 0)
    c["drained"] = bool(f.get("drained"))
    c["unsent"] = int(f.get("unsent_packets") or 0)
    c["drain_outcome"] = drain.get("outcome")
    c["abandoned"] = int(drain.get("abandoned") or 0)

    print(f"    结果({elapsed:.1f}s, status={run.status}): "
          f"标记={c['marks']} 丢包={c['drops']} 收包={c['recv']} CE={c['recv_ce']} "
          f"回告实收={c['fb_received']}(CE {c['fb_ce']}, 发 {c['fb_sent']}, 屏蔽 {c['fb_blocked']}) "
          f"速率 {c['initial_pps']}->{c['tail_send_pps']} pps "
          f"降幅={c['slowdown_ratio']} 降速次数={c['reductions']}")
    print(f"    收尾: drained={c['drained']} outcome={c['drain_outcome']} "
          f"unsent={c['unsent']}(qlen={c['qlen_end']}+abandoned={c['abandoned']}) "
          f"forwarded={q.get('forwarded', 0)}")

    passed = True
    for check_name, (ok, detail) in expect(run, f, q, c).items():
        passed = report.check(sid, check_name, ok, detail) and passed

    report.check(sid, "no-thread-errors", (c["thread_errors"] or 0) == 0,
                 f"thread_errors={c['thread_errors']}, run.errors={run.errors}")
    passed = passed and (c["thread_errors"] or 0) == 0
    report.check(sid, "status-done", run.status == "done", f"status={run.status}")
    passed = passed and run.status == "done"

    # 收尾账目核对：
    #   arrivals = dropped + forwarded + qlen_end + abandoned
    bookkeeping_gap = (
        q.get("arrivals", 0) - q.get("dropped", 0) - q.get("forwarded", 0)
        - q.get("qlen", 0) - c["abandoned"]
    )
    if drain_expect == "drained":
        ok_drain = c["drained"] and c["unsent"] == 0 and c["qlen_end"] == 0
        passed = report.check(
            sid, "收尾干净排空", ok_drain,
            f"drained={c['drained']} unsent={c['unsent']} qlen_end={c['qlen_end']} "
            f"outcome={c['drain_outcome']}"
        ) and passed
        passed = report.check(
            sid, "收尾账目闭合(无出队漏发)", bookkeeping_gap == 0,
            f"arrivals-dropped-forwarded-qlen-abandoned={bookkeeping_gap}（必须为 0）"
        ) and passed
    else:
        ok_timeout = (
            not c["drained"] and c["drain_outcome"] == "timeout" and c["unsent"] >= 50
            and bookkeeping_gap == 0
        )
        passed = report.check(
            sid, "收尾超时且单列未发包", ok_timeout,
            f"drained={c['drained']} outcome={c['drain_outcome']} unsent={c['unsent']} "
            f"bookkeeping_gap={bookkeeping_gap}（期望 unsent≥50 且账目闭合）"
        ) and passed
        verdict_ok = bool(run.verdict) and run.verdict.get("level") != "ok"
        passed = report.check(
            sid, "超时结论不得为验证通过", verdict_ok,
            f"verdict level={run.verdict.get('level') if run.verdict else None}, "
            f"title={run.verdict.get('title') if run.verdict else None}"
        ) and passed

    item = {
        "id": sid, "title": title, "params": params, "status": run.status,
        "elapsed_s": round(elapsed, 2), "metrics": c, "verdict": run.verdict,
        "drain": drain, "passed": passed,
    }
    report.scenario(item)
    return item


def expectations_open(run, f, q, c):
    return {
        "出口产生 CE 标记": (c["marks"] >= 20, f"marks={c['marks']}（期望 ≥20）"),
        "标记到达接收端(recv_ce)": (c["recv_ce"] >= 20, f"recv_ce={c['recv_ce']}（期望 ≥20）"),
        "回告畅通(发端实收)": (c["fb_received"] >= 100, f"fb_received={c['fb_received']}（期望 ≥100）"),
        "CE 回告到达发端": (c["fb_ce"] >= 10, f"fb_ce={c['fb_ce']}（期望 ≥10）"),
        "发端发生降速": (c["reductions"] >= 1, f"reductions={c['reductions']}"),
        "末段速率明显低于初值(≥15%)": (c["slowdown_ratio"] >= 0.15,
                                  f"slowdown={c['slowdown_ratio']:.3f}, "
                                  f"tail={c['tail_send_pps']}, initial={c['initial_pps']}"),
        "拥塞期出现尾丢(可选但预期)": (c["drops"] >= 1, f"drops={c['drops']}"),
    }


def expectations_blocked(run, f, q, c):
    initial = c["initial_pps"] or 1
    return {
        "屏蔽后发端 0 回告": (c["fb_received"] == 0, f"fb_received={c['fb_received']}（必须为 0）"),
        "接收端确有回告尝试被闸门丢弃": (c["fb_blocked"] >= 100, f"fb_blocked={c['fb_blocked']}（期望 ≥100）"),
        "发端 0 次降速": (c["reductions"] == 0, f"reductions={c['reductions']}"),
        "控制目标速率始终维持初值": (
            (c["target_pps_final"] or 0) >= initial * 0.98,
            f"target_final={c['target_pps_final']} vs initial={initial}",
        ),
        "全程实际平均速率维持初值 ≥85%": (
            (c["avg_send_pps"] or 0) >= initial * 0.85,
            f"avg_send_pps={c['avg_send_pps']} vs initial={initial}",
        ),
        "末段中位数速率降幅 <20%（抗调度抖动）": (
            c["slowdown_ratio"] < 0.20,
            f"slowdown={c['slowdown_ratio']:.3f}, tail_median={c['tail_send_pps']}",
        ),
        "出口仍在打标": (c["marks"] >= 20, f"marks={c['marks']}"),
        "持续拥塞导致大量丢包": (c["drops"] >= 100, f"drops={c['drops']}（期望 ≥100）"),
        "接收端仍读到 CE（标记本身不受回告影响）": (c["recv_ce"] >= 20, f"recv_ce={c['recv_ce']}"),
    }


def expectations_no_ecn(run, f, q, c):
    return {
        "关闭 ECN 后出口 0 标记": (c["marks"] == 0, f"marks={c['marks']}（必须为 0）"),
        "接收端 0 个 CE": (c["recv_ce"] == 0, f"recv_ce={c['recv_ce']}"),
        "非 ECT 拥塞仍尾丢": (c["drops"] >= 50, f"drops={c['drops']}（期望 ≥50）"),
        "未标记报文仍正常回告": (c["fb_received"] >= 100, f"fb_received={c['fb_received']}"),
        "TOS 分布中 CE 桶为 0": ((f.get("tos_dist") or {}).get("3", 0) == 0,
                              f"tos_dist={f.get('tos_dist')}"),
    }


def expectations_light(run, f, q, c):
    return {
        "轻载不触发标记": (c["marks"] == 0, f"marks={c['marks']}"),
        "轻载不丢包": (c["drops"] == 0, f"drops={c['drops']}"),
        "报文大部分到达接收端": (c["recv"] >= 100, f"recv={c['recv']}"),
        "回告正常": (c["fb_received"] >= 100, f"fb_received={c['fb_received']}"),
    }


def expectations_drain_timeout(run, f, q, c):
    # 这组参数在发送阶段足以形成完整 ECN 闭环（旧代码下结论会是“验证通过”），
    # 但 4s 内积压约 800+ 包、1Mbps 出口 5s 只能排空约 600 包，
    # 因此新收尾逻辑必须在 5s 限时到期时停止转发并把剩余包单列为未发。
    return {
        "发送阶段确实产生过大量 CE（证明不是负载本身无标记）": (
            c["marks"] >= 200, f"marks={c['marks']}（期望 ≥200）"),
        "发送阶段发端确实降速（旧逻辑会据此误判通过）": (
            c["reductions"] >= 3 and c["slowdown_ratio"] >= 0.3,
            f"reductions={c['reductions']}, slowdown={c['slowdown_ratio']:.3f}"),
        "最终仍有队列积压（超时前提成立）": (
            c["qlen_end"] > 0 or c["unsent"] > 0,
            f"qlen_end={c['qlen_end']}, unsent={c['unsent']}"),
        "落盘/结果带 5s 排空限时参数": (
            (f.get("drain_limit_s") or 0) == 5.0 and (f.get("receive_grace_s") or 0) == 1.0,
            f"drain_limit_s={f.get('drain_limit_s')}, grace={f.get('receive_grace_s')}"),
    }


def main() -> int:
    parser = argparse.ArgumentParser(description="ECN UDP trial headless self-test")
    parser.add_argument("--json", default=str(ROOT / "reports" / "selftest-result.json"),
                        help="JSON 报告输出路径")
    parser.add_argument("--quick", action="store_true", help="缩短时长，用于快速冒烟")
    args = parser.parse_args()

    print("=" * 72)
    print("ECN UDP 出口试跑 · 无头自测")
    print(f"时间: {datetime.now().isoformat(timespec='seconds')}")
    print(f"Python: {sys.version.split()[0]}  平台: {platform.platform()}")
    print(f"主机名: {socket.gethostname()}")
    print("=" * 72)

    report = Report()

    open_p = profile_params("congested")
    blocked_p = profile_params("blocked")
    noecn_p = profile_params("no_ecn")
    light_p = profile_params("light")
    timeout_p = profile_params("drain_timeout")
    if args.quick:
        open_p["duration_s"] = 5
        blocked_p["duration_s"] = 5
        noecn_p["duration_s"] = 5
        light_p["duration_s"] = 4
        timeout_p["duration_s"] = 3
    else:
        # 自测使用略短于页面默认的时长，仍完整覆盖“建队-标记-闭环降速/中断对照”
        open_p["duration_s"] = 8
        blocked_p["duration_s"] = 8
        noecn_p["duration_s"] = 6
        light_p["duration_s"] = 5
        # drain_timeout 保持样例原值（4s 发送 + 真实 5s 排空限时，不可缩短）

    run_scenario(report, "A-open", "拥塞负载 + 回告畅通（ECN 闭环应降速）",
                open_p, expectations_open)
    run_scenario(report, "B-blocked", "同一拥塞负载 + 屏蔽回告（对照：不应降速）",
                 blocked_p, expectations_blocked)
    run_scenario(report, "C-no-ecn", "拥塞负载 + 关闭 ECN（只丢不标）",
                 noecn_p, expectations_no_ecn)
    run_scenario(report, "D-light", "轻载对照（不触标记线）",
                 light_p, expectations_light)
    run_scenario(report, "E-drain-timeout", "大积压 + 5s 排空限时超时（必须标未排空且不判通过）",
                 timeout_p, expectations_drain_timeout, drain_expect="timeout")

    total = len(report.checks)
    passed = sum(1 for ch in report.checks if ch["pass"])
    scenarios_passed = all(s.get("passed") for s in report.scenarios)
    all_ok = passed == total and scenarios_passed

    print("\n" + "=" * 72)
    print(f"断言合计 {passed}/{total} 通过；场景通过 "
          f"{sum(1 for s in report.scenarios if s.get('passed'))}/{len(report.scenarios)}")
    print("结论:", "全部通过 ✅" if all_ok else "存在失败 ❌")
    print("=" * 72)

    out_path = Path(args.json)
    out_path.parent.mkdir(parents=True, exist_ok=True)
    payload = {
        "generated_at": datetime.now().isoformat(timespec="seconds"),
        "python": sys.version.split()[0],
        "platform": platform.platform(),
        "hostname": socket.gethostname(),
        "all_passed": all_ok,
        "checks_total": total,
        "checks_passed": passed,
        "scenarios": report.scenarios,
        "checks": report.checks,
    }
    out_path.write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8")
    print(f"JSON 报告已写入: {out_path}")
    return 0 if all_ok else 1


if __name__ == "__main__":
    sys.exit(main())
