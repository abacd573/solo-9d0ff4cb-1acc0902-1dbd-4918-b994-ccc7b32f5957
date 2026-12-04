"""试跑收尾（排空限时 / 未发包单列 / 账目闭合 / 超时不通过）回归测试。

两个真实 UDP 集成用例通过把 DrainState 的限时/接收窗口调小来保持套件快速；
真实的 5s/1s 常量路径由 scripts/drain_check.py 与 scripts/selftest.py 的
E-drain-timeout 场景（不缩短限时）覆盖。
"""

import json
import tempfile
import time
import unittest
from pathlib import Path

from app.runner import DrainState, TestRunner


LIGHT_PARAMS = {
    "rate_pps": 40, "packet_size": 512, "duration_s": 2,
    "egress_mbps": 2.0, "queue_capacity": 100, "mark_threshold": 20,
    "ecn_enabled": True, "block_feedback": False,
    "control_interval_s": 0.5, "decrease_factor": 0.6, "recovery_factor": 1.12,
}

# 极低出口带宽 + 短时长 + 大容量队列：停发时必然积压数百包，
# 0.4s 排空限时（测试中缩短）只能转发个位数包。
HEAVY_PARAMS = {
    "rate_pps": 500, "packet_size": 1000, "duration_s": 1.5,
    "egress_mbps": 0.05, "queue_capacity": 1000, "mark_threshold": 20,
    "ecn_enabled": True, "block_feedback": False,
    "control_interval_s": 0.5, "decrease_factor": 0.6, "recovery_factor": 1.12,
}


class DrainStateUnitTests(unittest.TestCase):
    def test_pending_gauge_and_unsent_accounting(self):
        d = DrainState(limit_s=5.0, grace_s=1.0)
        now0 = time.monotonic()
        d.begin_forwarding(now0)
        d.pending_enter()
        d.observe(queued=3, pending=1)
        snap = d.snapshot()
        self.assertEqual(snap["phase"], "forwarding")
        self.assertEqual(snap["queued"], 3)
        self.assertEqual(snap["pending"], 1)
        self.assertGreater(snap["remaining_s"], 4.9)
        # 出队包成功发送 -> 仪表销账
        d.pending_done_sent()
        self.assertEqual(d.pending_value(), 0)
        # 另一个出队包被超时中止 -> abandoned
        d.pending_enter()
        d.pending_abandoned()
        self.assertEqual(d.abandoned_value(), 1)
        d.set_outcome("timeout", now0 + 5.0)
        d.begin_receiving(now0 + 5.0)
        d.complete(unsent_packets=3 + 1, now=now0 + 6.0)
        snap = d.snapshot()
        self.assertEqual(snap["phase"], "done")
        self.assertEqual(snap["outcome"], "timeout")
        self.assertFalse(snap["drained"])
        self.assertEqual(snap["unsent_packets"], 4)
        self.assertFalse(snap["halted"])


class DrainRunIntegrationTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.data_dir = Path(self.tmp.name) / "runs"
        self.runner = TestRunner(data_dir=str(self.data_dir))

    def tearDown(self):
        self.tmp.cleanup()

    def test_light_run_drains_cleanly_and_books_close(self):
        self.runner.start(LIGHT_PARAMS)
        run = self.runner.current
        self.assertIsNotNone(run)
        run.drain.grace_s = 0.3  # 缩短接收窗口，加快测试
        run = self.runner.wait_until_finished(timeout=30)

        self.assertEqual(run.status, "done")
        f = run.final
        q = f["queue"]
        self.assertTrue(f["drained"], f"drain={f.get('drain')}")
        self.assertEqual(f["unsent_packets"], 0)
        self.assertEqual(q["qlen"], 0)
        self.assertEqual(q["arrivals"], q["dropped"] + q["forwarded"])

        # 落盘 JSON 也必须标明排空
        path = self.data_dir / f"{run.run_id}.json"
        self.assertTrue(path.exists())
        obj = json.loads(path.read_text(encoding="utf-8"))
        self.assertTrue(obj["final"]["drained"])

    def test_heavy_backlog_timeout_counts_unsent_and_blocks_pass(self):
        self.runner.start(HEAVY_PARAMS)
        run = self.runner.current
        self.assertIsNotNone(run)
        # 在收尾开始前把限时调小（活跃阶段有 1.5s，足够完成注入）
        run.drain.limit_s = 0.4
        run.drain.grace_s = 0.2
        run = self.runner.wait_until_finished(timeout=30)

        self.assertEqual(run.status, "done")
        f = run.final
        q = f["queue"]
        d = f["drain"]
        self.assertFalse(f["drained"])
        self.assertEqual(d["outcome"], "timeout")
        self.assertGreaterEqual(f["unsent_packets"], 50)
        # 恒等闭合：arrivals = dropped + forwarded + qlen + abandoned
        self.assertEqual(
            q["arrivals"] - q["dropped"] - q["forwarded"],
            f["unsent_packets"],
        )
        self.assertEqual(
            f["unsent_packets"], q["qlen"] + d["abandoned"],
        )
        # 超时绝不能是“验证通过”
        self.assertNotEqual(run.verdict["level"], "ok")
        self.assertFalse(str(run.verdict["title"]).startswith("验证通过"))
        # 落盘报告同步标记
        obj = json.loads((self.data_dir / f"{run.run_id}.json").read_text(encoding="utf-8"))
        self.assertFalse(obj["final"]["drained"])
        self.assertNotEqual(obj["verdict"]["level"], "ok")

    def test_start_rejected_while_stopping_then_allowed_after(self):
        self.runner.start(HEAVY_PARAMS)
        run = self.runner.current
        run.drain.limit_s = 0.4
        run.drain.grace_s = 0.2
        # 等进入 running 后请求停止（用户停止路径）
        deadline = time.monotonic() + 5
        while time.monotonic() < deadline:
            cur = self.runner.get_current()
            if cur and cur["status"] == "running":
                break
            time.sleep(0.02)
        self.runner.request_stop()
        # 收尾中新一轮必须被拒
        with self.assertRaises(RuntimeError):
            self.runner.start(LIGHT_PARAMS)
        run = self.runner.wait_until_finished(timeout=30)
        self.assertEqual(run.status, "stopped")
        # 结果落定后可以开新一轮
        status = self.runner.start(LIGHT_PARAMS)
        self.assertIn(status["status"], ("starting", "running"))
        run2 = self.runner.wait_until_finished(timeout=30)
        self.assertEqual(run2.status, "done")
        self.assertTrue(run2.final["drained"])


if __name__ == "__main__":
    unittest.main(verbosity=2)
