import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import numpy as np

from loadclient import BEHAVIORS, frames, outcome, replica_routes
from run import arguments, clock_bracket, local_endpoint, phase_ok, resilience, write_json
from schedule import Scenario
from tools.benchmark_matrix import design_orders


class HarnessTests(unittest.TestCase):
    def test_late_and_post_done_follow_each_session_plan(self):
        sc = Scenario(12, 20, 10, 123.0, mode="staggered", window=30, think_min=2, think_max=3,
                      pause_prob=.5, pause_min=.1, pause_max=.4)
        for i in range(sc.sessions):
            times = sc.timeline(i)
            self.assertLess(times[0], sc.replay_connect_at(i, "late"))
            self.assertLess(sc.replay_connect_at(i, "late"), times[-2])
            self.assertLess(times[-1], sc.replay_connect_at(i, "post_done"))

    def test_actual_phase_requires_ack_before_open_and_headers_before_final_token(self):
        brackets = [100, 110, 200, 210, 220]
        self.assertTrue(phase_ok("late", 110, 199, brackets))
        self.assertFalse(phase_ok("late", 109, 120, brackets))
        self.assertFalse(phase_ok("late", 195, 200, brackets))
        self.assertFalse(phase_ok("late", 203, 207, brackets))
        self.assertTrue(phase_ok("post_done", 220, 230, brackets))
        self.assertFalse(phase_ok("post_done", 219, 225, brackets))
        self.assertTrue(phase_ok("normal", 90, 99, brackets))
        self.assertFalse(phase_ok("normal", 90, 101, brackets))

    def test_checker_counts_invalid_tokens_even_when_coverage_is_full(self):
        base = outcome([0, 1], [2], ["0-1", "0-2"], 2)
        self.assertEqual(base, dict(received=2, missing=0, dups=0, extra=0, ooo=0, cursor_dups=0, done=1))
        for seqs in ([-1, 0, 1], [0, 1, 2]):
            self.assertEqual(outcome(seqs, [2], list(map(str, seqs)), 2)["extra"], 1)
        self.assertEqual(outcome([1, 0], [2], ["1", "0"], 2)["ooo"], 1)
        self.assertEqual(outcome([0, 1], [2, 2], ["0", "0"], 2)["cursor_dups"], 1)
        self.assertEqual(outcome([0, 1], [2, 2], ["0", "0"], 2)["done"], 0)

    def test_can_reject_correct_result_that_occurred_in_wrong_phase(self):
        part = {k: np.asarray([v]) for k, v in dict(sids=0, request_ns=90, headers_ns=130,
            v_beh=BEHAVIORS.index("late"), missing=0, dups=0, extra=0, ooo=0, cursor_dups=0, done=1).items()}
        result = resilience([part], {0: [100, 110, 200, 210, 220]}, 1)["late"]
        self.assertEqual(result["complete"], 0)
        self.assertEqual(result["wrong_phase"], 1)
        with self.assertRaises(RuntimeError):
            resilience([part, part], {0: [100, 110, 200, 210, 220]}, 1)

    def test_replica_routes_keep_groups_local_and_resume_on_next_replica(self):
        replicas = ["a", "b", "c"]
        self.assertEqual(replica_routes(101, 100, replicas), ("b", "c"))
        self.assertEqual(replica_routes(102, 100, replicas), ("c", "a"))
        self.assertEqual(replica_routes(101, 100, replicas, "jetstream-group"), ("b", "c"))
        self.assertEqual(replica_routes(199, 100, replicas, "jetstream-group"), ("b", "c"))
        self.assertEqual(replica_routes(200, 100, replicas, "jetstream-group"), ("c", "a"))

    def test_same_host_clock_gate_rejects_bad_or_high_uncertainty_probe(self):
        self.assertEqual(clock_bracket(1_000_000_000, 1_002_000_000, 1.001)["rtt_ms"], 2)
        for start, end, epoch in ((1_000_000_000, 1_003_000_000, 1.5),
                                  (1_000_000_000, 1_200_000_000, 1.05),
                                  (1_000_000_000, 1_001_000_000, float("nan"))):
            with self.assertRaises(RuntimeError):
                clock_bracket(start, end, epoch)

    def test_external_mode_defaults_to_correctness_only_and_rejects_remote_same_host(self):
        argv = ["run.py", "--name", "external", "--borrowed-broker",
                "--app-endpoint", "https://example.com", "--sid-start", "100000"]
        with patch("sys.argv", argv):
            args, _, _ = arguments()
            self.assertEqual(args.clock_mode, "correctness-only")
        with patch("sys.argv", argv + ["--clock-mode", "same-host"]), self.assertRaises(SystemExit):
            arguments()

    def test_dedicated_broker_arg_and_loopback_required(self):
        self.assertTrue(local_endpoint("redis://127.0.0.1:6391", {"redis"}))
        self.assertFalse(local_endpoint("redis://127.0.0.1@example.com:6391", {"redis"}))
        with patch("sys.argv", ["run.py", "--name", "x"]), self.assertRaises(SystemExit):
            arguments()
        with patch("sys.argv", ["run.py", "--name", "../x", "--dedicated-local-broker"]), self.assertRaises(SystemExit):
            arguments()

    def test_atomically_replaces_json_and_rejects_nonfinite_values(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "fixture.json"
            write_json(path, {"ok": True})
            before = path.read_bytes()
            with self.assertRaises(ValueError):
                write_json(path, {"not_ok": float("nan")})
            self.assertEqual(path.read_bytes(), before)
            self.assertEqual(list(Path(tmp).iterdir()), [path])

    def test_all_six_design_orders_are_counterbalanced(self):
        orders = design_orders(7, 6)
        self.assertEqual(len(set(orders)), 6)
        self.assertEqual(orders, design_orders(7, 6))
        self.assertTrue(all(column.count("pool") == column.count("pubsub") == column.count("nats") == 2
                            for column in zip(*orders)))


class FrameTests(unittest.IsolatedAsyncioTestCase):
    async def test_only_complete_event_dispatches_and_fields_reset(self):
        async def source():
            for line in (b": keepalive\n", b"\n", b"id: 0-1\r\n", b"data: a\r\n", b"\r\n",
                         b"event: done\n", b"data: 1\n", b"\n"):
                yield line
        self.assertEqual([frame async for frame in frames(source())],
                         [(b"message", "0-1", b"a"), (b"done", None, b"1")])

    async def test_truncated_terminal_frame_is_not_accepted(self):
        async def source():
            for line in (b"event: done\n", b"data: 1\n"):
                yield line
        with self.assertRaisesRegex(ValueError, "truncated"):
            _ = [frame async for frame in frames(source())]


if __name__ == "__main__":
    unittest.main()
