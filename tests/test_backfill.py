"""Unit tests for the backfill state store / coordinator (no network)."""
import asyncio
import json
import os
import sys
import tempfile
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "app"))

import backfill  # noqa: E402
import core  # noqa: E402
from config import SwitchoverStore  # noqa: E402

T = 1796025600
INITIAL = T - 3600
OLD = [(T - 3600, 1000), (T - 2700, 1150), (T - 1800, 50), (T - 1200, 200),
       (T - 600, 380), (T - 300, 470), (T - 120, 560), (T - 60, 610),
       (T - 10, 640)]
NEW = [(T + 5, 3), (T + 60, 40), (T + 120, 95), (T + 300, 200),
       (T + 600, 10), (T + 1800, 400), (T + 3600, 900)]


def make_state(path=None, initial=INITIAL):
    return backfill.BackfillStateStore(path, initial, "http_requests_total", None)


def make_fetcher(down=(), gate=None, calls=None):
    async def fetcher(shard, lo, hi):
        if calls is not None:
            calls.append(shard)
        if gate is not None:
            await gate.wait()
        if shard in down:
            raise core.ShardUnavailable(shard, "connection refused (simulated)")
        data = OLD if shard == "old" else NEW
        return [(t, v) for t, v in data if lo <= t <= hi]

    return fetcher


def run(fn):
    return asyncio.run(fn)


def full_backfill(state, switchover, target, fetcher, lookback=300):
    svc = backfill.BackfillService(state, switchover, lookback)
    return run(svc.backfill(target, fetcher))


class BasicBackfillTest(unittest.TestCase):
    def test_starts_at_initial_with_zero(self):
        st = make_state()
        snap = st.snapshot()
        self.assertEqual(snap["progress"], INITIAL)
        self.assertEqual(snap["total"], 0)

    def test_matches_query_over_same_range(self):
        st = make_state()
        sw = SwitchoverStore(T)
        r = full_backfill(st, sw, T + 3600, make_fetcher())
        # execute_query(INITIAL, T+3600) == 1890 on the fixture samples
        self.assertFalse(r["already_covered"])
        self.assertEqual(r["from_progress"], INITIAL)
        self.assertEqual(r["increment"], 1890)
        self.assertEqual(st.snapshot()["total"], 1890)
        self.assertEqual(st.snapshot()["progress"], T + 3600)

    def test_incremental_chunks_sum_to_one_shot(self):
        one = make_state()
        full_backfill(one, SwitchoverStore(T), T + 3600, make_fetcher())

        many = make_state()
        sw = SwitchoverStore(T)
        for target in (T, T + 1800, T + 3600):
            r = full_backfill(many, sw, target, make_fetcher())
            self.assertFalse(r["already_covered"])
        self.assertEqual(many.snapshot()["total"], one.snapshot()["total"])
        self.assertEqual(many.snapshot()["progress"], T + 3600)
        # chunks: up to T = 790, T..T+1800 = 600, T+1800..T+3600 = 500
        self.assertEqual(many.snapshot()["resets"], 3)

    def test_target_already_covered_is_noop(self):
        st = make_state()
        sw = SwitchoverStore(T)
        full_backfill(st, sw, T + 1800, make_fetcher())
        before = st.snapshot()
        calls = []
        r = full_backfill(st, sw, T + 600, make_fetcher(calls=calls))
        self.assertTrue(r["already_covered"])
        self.assertEqual(r["increment"], 0)
        self.assertEqual(calls, [])
        self.assertEqual(st.snapshot()["total"], before["total"])
        self.assertEqual(st.snapshot()["progress"], before["progress"])

    def test_target_before_initial_rejected(self):
        st = make_state()
        with self.assertRaises(core.InvalidRequest):
            full_backfill(st, SwitchoverStore(T), INITIAL - 1, make_fetcher())

    def test_execute_query_errors_are_propagated(self):
        st = make_state()
        sw = SwitchoverStore(T)
        full_backfill(st, sw, T + 600, make_fetcher())
        before = st.snapshot()
        # baseline at T+600 exists, but nothing in (T+600, T+800]
        with self.assertRaises(core.NoSamplesInWindow):
            full_backfill(st, sw, T + 800, make_fetcher())
        self.assertEqual(st.snapshot()["total"], before["total"])
        self.assertEqual(st.snapshot()["progress"], before["progress"])
        # fresh state whose baseline window [T+900, T+1200] has no samples
        empty = make_state(initial=T + 1200)
        with self.assertRaises(core.MissingBaseline):
            full_backfill(empty, sw, T + 1500, make_fetcher())

    def test_progress_cannot_move_backwards(self):
        st = make_state()
        st.commit(10, 0, T, T)
        with self.assertRaises(ValueError):
            st.commit(1, 0, T - 1, T - 1)


class FailureKeepsConfirmedTest(unittest.TestCase):
    def test_shard_failure_keeps_previous_state(self):
        st = make_state()
        sw = SwitchoverStore(T)
        full_backfill(st, sw, T - 1200, make_fetcher())
        before = st.snapshot()
        self.assertEqual(before["total"], 350)  # 1150 -> 50 -> 200: 50+200
        self.assertEqual(before["progress"], T - 1200)

        # window includes the new shard -> old shard is needed; take it down
        with self.assertRaises(core.ShardUnavailable):
            full_backfill(st, sw, T + 3600, make_fetcher(down=("old",)))
        after = st.snapshot()
        self.assertEqual(after["total"], before["total"])
        self.assertEqual(after["progress"], before["progress"])
        # the retry after recovery picks up the whole range
        r = full_backfill(st, sw, T + 3600, make_fetcher())
        self.assertEqual(st.snapshot()["total"], 1890)
        self.assertEqual(r["from_progress"], before["progress"])


class SwitchoverRollbackTest(unittest.TestCase):
    def _setup(self):
        st = make_state()
        sw = SwitchoverStore(T)
        full_backfill(st, sw, T - 600, make_fetcher())
        return st, sw

    def test_rollback_when_switchover_edited_in_flight(self):
        st, sw = self._setup()
        before = st.snapshot()
        gate = asyncio.Event()

        async def scenario():
            svc = backfill.BackfillService(st, sw, 300)
            task = asyncio.create_task(
                svc.backfill(T + 3600, make_fetcher(gate=gate))
            )
            await asyncio.sleep(0.05)      # let the read start
            sw.update(T + 1800)            # duty officer revises
            gate.set()
            return await task

        with self.assertRaises(backfill.SwitchoverChanged) as ctx:
            run(scenario())
        self.assertIn("switchover was edited", str(ctx.exception.detail))
        after = st.snapshot()
        self.assertEqual(after["total"], before["total"])
        self.assertEqual(after["progress"], before["progress"])

    def test_rollback_even_when_switchover_restored(self):
        st, sw = self._setup()
        before = st.snapshot()
        gate = asyncio.Event()

        async def scenario():
            svc = backfill.BackfillService(st, sw, 300)
            task = asyncio.create_task(
                svc.backfill(T + 3600, make_fetcher(gate=gate))
            )
            await asyncio.sleep(0.05)
            sw.update(T + 1800)
            sw.update(T)                   # same value as when it started
            gate.set()
            return await task

        with self.assertRaises(backfill.SwitchoverChanged):
            run(scenario())
        self.assertEqual(st.snapshot()["total"], before["total"])
        self.assertEqual(st.snapshot()["progress"], before["progress"])
        # an attempt started after the dust settles succeeds
        full_backfill(st, sw, T + 3600, make_fetcher())
        self.assertEqual(st.snapshot()["progress"], T + 3600)


    def test_rollback_when_switchover_edited_while_queued(self):
        st, sw = self._setup()
        before = st.snapshot()
        gate = asyncio.Event()

        async def scenario():
            svc = backfill.BackfillService(st, sw, 300)
            first = asyncio.create_task(
                svc.backfill(T + 1800, make_fetcher(gate=gate))
            )
            await asyncio.sleep(0.05)      # first request holds the lock
            second = asyncio.create_task(
                svc.backfill(T + 3600, make_fetcher(gate=gate))
            )
            await asyncio.sleep(0.05)      # second is queued behind it
            sw.update(T + 900)             # edited while second waits
            gate.set()
            return await asyncio.gather(first, second, return_exceptions=True)

        first, second = run(scenario())
        # the in-flight first attempt is rolled back
        self.assertIsInstance(first, backfill.SwitchoverChanged)
        # the queued attempt refuses to commit too, even though its own
        # read happened after the edit and succeeded
        self.assertIsInstance(second, backfill.SwitchoverChanged)
        self.assertEqual(st.snapshot()["total"], before["total"])
        self.assertEqual(st.snapshot()["progress"], before["progress"])


class ConcurrencyTest(unittest.TestCase):
    def test_concurrent_targets_count_each_segment_once(self):
        st = make_state()
        sw = SwitchoverStore(T)
        gate = asyncio.Event()
        calls = []

        async def scenario():
            svc = backfill.BackfillService(st, sw, 300)
            # both accepted before either read finishes
            t1 = asyncio.create_task(
                svc.backfill(T + 1800, make_fetcher(gate=gate, calls=calls))
            )
            t2 = asyncio.create_task(
                svc.backfill(T + 3600, make_fetcher(gate=gate, calls=calls))
            )
            await asyncio.sleep(0.05)
            gate.set()
            return await asyncio.gather(t1, t2)

        r1, r2 = run(scenario())
        self.assertEqual(st.snapshot()["total"], 1890)
        self.assertEqual(st.snapshot()["progress"], T + 3600)
        increments = [r1["increment"], r2["increment"]]
        self.assertEqual(sum(increments), 1890)
        # the later target saw the first commit as its starting point
        later = max((r1, r2), key=lambda r: r["from_progress"])
        self.assertGreater(later["from_progress"], INITIAL)

    def test_in_progress_flag_not_set_at_rest(self):
        st = make_state()
        svc = backfill.BackfillService(st, SwitchoverStore(T), 300)
        self.assertFalse(svc.in_progress)


class PersistenceTest(unittest.TestCase):
    def test_state_survives_restart(self):
        with tempfile.TemporaryDirectory() as d:
            path = os.path.join(d, "backfill.json")
            st = make_state(path)
            sw = SwitchoverStore(T)
            full_backfill(st, sw, T + 1800, make_fetcher())
            expected = st.snapshot()

            with open(path, "r", encoding="utf-8") as fh:
                doc = json.load(fh)
            self.assertEqual(doc["total"], expected["total"])
            self.assertEqual(doc["progress"], expected["progress"])

            restored = make_state(path)
            self.assertTrue(restored.loaded_from_disk)
            snap = restored.snapshot()
            self.assertEqual(snap["total"], expected["total"])
            self.assertEqual(snap["progress"], expected["progress"])
            self.assertEqual(snap["initial"], INITIAL)

            # resumes from the confirmed progress, not from INITIAL
            r = full_backfill(restored, sw, T + 3600, make_fetcher())
            self.assertEqual(r["from_progress"], expected["progress"])
            self.assertEqual(restored.snapshot()["total"], 1890)

    def test_state_for_other_initial_is_ignored(self):
        with tempfile.TemporaryDirectory() as d:
            path = os.path.join(d, "backfill.json")
            st = make_state(path)
            full_backfill(st, SwitchoverStore(T), T + 1800, make_fetcher())

            other = make_state(path, initial=T - 7200)
            self.assertFalse(other.loaded_from_disk)
            self.assertEqual(other.snapshot()["total"], 0)

    def test_malformed_state_falls_back_to_zero(self):
        with tempfile.TemporaryDirectory() as d:
            path = os.path.join(d, "backfill.json")
            with open(path, "w", encoding="utf-8") as fh:
                fh.write("{not json")
            st = make_state(path)
            self.assertFalse(st.loaded_from_disk)
            self.assertEqual(st.snapshot()["total"], 0)

    def test_persist_failure_does_not_advance_memory(self):
        with tempfile.TemporaryDirectory() as d:
            blocked = os.path.join(d, "state")
            # a regular file where the state directory should be
            with open(blocked, "w", encoding="utf-8") as fh:
                fh.write("x")
            st = make_state(os.path.join(blocked, "backfill.json"))
            with self.assertRaises(backfill.StatePersistenceError):
                st.commit(5, 0, T, T)
            self.assertEqual(st.snapshot()["total"], 0)
            self.assertEqual(st.snapshot()["progress"], INITIAL)


class MetricsTest(unittest.TestCase):
    def test_metrics_render_confirmed_values(self):
        st = make_state()
        full_backfill(st, SwitchoverStore(T), T + 1800, make_fetcher())
        text = backfill.render_metrics(st.snapshot())
        self.assertIn("gateway_backfill_requests_total 1390", text)
        self.assertIn(
            f"gateway_backfill_progress_timestamp_seconds {T + 1800}", text
        )
        self.assertIn(
            f"gateway_backfill_initial_timestamp_seconds {INITIAL}", text
        )
        self.assertIn("gateway_backfill_resets_total 3", text)
        self.assertIn("gateway_backfill_in_progress 0", text)
        self.assertIn("# TYPE gateway_backfill_requests_total counter", text)

    def test_metrics_before_any_backfill(self):
        text = backfill.render_metrics(make_state().snapshot())
        self.assertIn("gateway_backfill_requests_total 0", text)
        self.assertIn(
            f"gateway_backfill_progress_timestamp_seconds {INITIAL}", text
        )
        self.assertIn(
            "gateway_backfill_last_success_timestamp_seconds 0", text
        )


if __name__ == "__main__":
    unittest.main(verbosity=2)
