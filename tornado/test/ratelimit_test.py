import os
import shutil
import sqlite3
import tempfile
import threading

from tornado.ratelimit import AdmissionResult, SlidingWindowRateLimiter
from tornado.test.util import TestCase


class FakeClock:
    def __init__(self, start: float = 1000.0) -> None:
        self.value = start

    def now(self) -> float:
        return self.value


class RateLimitTest(TestCase):
    def setUp(self) -> None:
        self.tmpdir = tempfile.mkdtemp(prefix="tornado-ratelimit-")
        self.path = os.path.join(self.tmpdir, "quota.db")

    def tearDown(self) -> None:
        shutil.rmtree(self.tmpdir, ignore_errors=True)

    def make_limiter(self, **kwargs):
        kwargs.setdefault("path", self.path)
        limiter = SlidingWindowRateLimiter(**kwargs)
        self.addCleanup(limiter.close)
        return limiter

    def test_sixty_requests_are_admitted_then_the_window_is_full(self) -> None:
        clock = FakeClock()
        limiter = self.make_limiter(limit=60, window_seconds=60.0, clock=clock)
        for index in range(60):
            result = limiter.admit("visitor-a")
            self.assertTrue(result.allowed)
            self.assertEqual(result.count, index + 1)
            self.assertEqual(result.limit, 60)

        blocked = limiter.admit("visitor-a")
        self.assertFalse(blocked.allowed)
        self.assertEqual(blocked.count, 60)
        self.assertIsNotNone(blocked.retry_after)

        # Another visitor has an independent budget.
        other = limiter.admit("visitor-b")
        self.assertTrue(other.allowed)
        self.assertEqual(other.count, 1)

    def test_sliding_window_expires_exactly_one_minute_later(self) -> None:
        clock = FakeClock()
        limiter = self.make_limiter(limit=3, window_seconds=60.0, clock=clock)
        self.assertTrue(limiter.admit("v").allowed)
        clock.value += 30.0
        self.assertTrue(limiter.admit("v").allowed)
        clock.value += 0.5
        self.assertTrue(limiter.admit("v").allowed)
        self.assertFalse(limiter.admit("v").allowed)

        # One moment before the oldest event ages out the window is full.
        clock.value = 1059.5
        self.assertFalse(limiter.admit("v").allowed)

        # At exactly one minute the oldest event leaves the rolling window
        # and one slot opens; the two newer events are still counted.
        clock.value = 1060.0
        result = limiter.admit("v")
        self.assertTrue(result.allowed)
        self.assertEqual(result.count, 3)

        # After every in-window event ages out, the window has refilled.
        clock.value = 1121.0
        self.assertEqual(limiter.count("v"), 0)
        self.assertTrue(limiter.admit("v").allowed)

    def test_two_limiters_share_one_ledger(self) -> None:
        first = self.make_limiter(limit=60, window_seconds=60.0)
        second = self.make_limiter(limit=60, window_seconds=60.0)
        for index in range(30):
            self.assertTrue(first.admit("v").allowed)
        for index in range(30):
            self.assertTrue(second.admit("v").allowed)
        # The 61st request is rejected regardless of which instance sees it.
        self.assertFalse(first.admit("v").allowed)
        self.assertFalse(second.admit("v").allowed)

    def test_counts_survive_restart(self) -> None:
        limiter = self.make_limiter(limit=60, window_seconds=60.0)
        for _ in range(45):
            self.assertTrue(limiter.admit("v").allowed)
        limiter.close()

        restarted = self.make_limiter(limit=60, window_seconds=60.0)
        self.assertEqual(restarted.count("v"), 45)
        for _ in range(15):
            self.assertTrue(restarted.admit("v").allowed)
        self.assertFalse(restarted.admit("v").allowed)

    def test_replacement_machine_keeps_the_quota(self) -> None:
        # A different limiter object on a "new machine" points at the same
        # durable file, so the remaining budget must not be reset.
        first = self.make_limiter(limit=10, window_seconds=60.0)
        for _ in range(10):
            first.admit("v")
        first.close()
        replacement = self.make_limiter(limit=10, window_seconds=60.0)
        self.assertEqual(replacement.count("v"), 10)
        self.assertFalse(replacement.admit("v").allowed)

    def test_legacy_integer_counters_are_migrated(self) -> None:
        legacy_path = os.path.join(self.tmpdir, "legacy.txt")
        with open(legacy_path, "w", encoding="utf-8") as legacy:
            legacy.write("alice 7\n")
            legacy.write("bob 0\n")
            # Garbage and partial records decode as missing (zero).
            legacy.write("carol not-a-number\n")
            legacy.write("dave\n")
            legacy.write("eve 3 extra fields\n")

        limiter = self.make_limiter(
            limit=60, window_seconds=60.0, legacy_path=legacy_path
        )
        self.assertEqual(limiter.count("alice"), 7)
        self.assertEqual(limiter.count("bob"), 0)
        self.assertEqual(limiter.count("carol"), 0)
        self.assertEqual(limiter.count("dave"), 0)
        self.assertEqual(limiter.count("eve"), 3)

        alice = limiter.admit("alice")
        self.assertTrue(alice.allowed)
        self.assertEqual(alice.count, 8)

        # Migration runs once; reopening must not import the file again.
        limiter.close()
        reopened = self.make_limiter(
            limit=60, window_seconds=60.0, legacy_path=legacy_path
        )
        self.assertEqual(reopened.count("alice"), 8)

    def test_legacy_count_above_the_limit_is_clamped(self) -> None:
        legacy_path = os.path.join(self.tmpdir, "legacy.txt")
        with open(legacy_path, "w", encoding="utf-8") as legacy:
            legacy.write("alice 999\n")
        limiter = self.make_limiter(
            limit=10, window_seconds=60.0, legacy_path=legacy_path
        )
        # The inherited total cannot exceed the current window's capacity.
        self.assertEqual(limiter.count("alice"), 10)
        self.assertFalse(limiter.admit("alice").allowed)

    def test_missing_legacy_file_is_treated_as_zero(self) -> None:
        missing = os.path.join(self.tmpdir, "does-not-exist.txt")
        limiter = self.make_limiter(
            limit=60, window_seconds=60.0, legacy_path=missing
        )
        self.assertEqual(limiter.count("anyone"), 0)
        self.assertTrue(limiter.admit("anyone").allowed)

    def test_corrupt_ledger_is_quarantined_and_treated_as_empty(self) -> None:
        limiter = self.make_limiter(limit=60, window_seconds=60.0)
        limiter.admit("v")
        limiter.close()

        # Simulate a torn write leaving an undecodable database behind.
        with open(self.path, "wb") as broken:
            broken.write(b"this is not a sqlite database" * 16)

        recovered = self.make_limiter(limit=60, window_seconds=60.0)
        self.assertEqual(recovered.count("v"), 0)
        self.assertTrue(recovered.admit("v").allowed)
        recovered.close()

        # The corrupt remnants are kept on disk for inspection.
        remnants = [
            name
            for name in os.listdir(self.tmpdir)
            if name.startswith("quota.db") and "corrupt" in name
        ]
        self.assertTrue(remnants)

    def test_repeated_request_id_is_charged_once(self) -> None:
        limiter = self.make_limiter(limit=60, window_seconds=60.0)
        first = limiter.admit("v", request_id="knock-1")
        second = limiter.admit("v", request_id="knock-1")
        third = limiter.admit("v", request_id="knock-1")
        self.assertTrue(first.allowed)
        self.assertTrue(second.allowed)
        self.assertTrue(third.allowed)
        self.assertEqual(limiter.count("v"), 1)

        # A different request id from the same visitor is a new charge.
        self.assertEqual(limiter.admit("v", request_id="knock-2").count, 2)

    def test_concurrent_admissions_never_overwrite_each_other(self) -> None:
        limiter = self.make_limiter(limit=60, window_seconds=60.0)
        errors = []

        def worker() -> None:
            try:
                for _ in range(100):
                    limiter.admit("v")
            except BaseException as exc:  # pragma: no cover - failure path
                errors.append(exc)

        threads = [threading.Thread(target=worker) for _ in range(8)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join()

        self.assertEqual(errors, [])
        self.assertEqual(limiter.count("v"), 60)

    def test_concurrent_identical_request_ids_count_once(self) -> None:
        limiter = self.make_limiter(limit=60, window_seconds=60.0)
        barrier = threading.Barrier(8)
        results = []

        def worker() -> None:
            barrier.wait()
            results.append(limiter.admit("v", request_id="once"))

        threads = [threading.Thread(target=worker) for _ in range(8)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join()

        self.assertTrue(all(result.allowed for result in results))
        self.assertEqual(limiter.count("v"), 1)

    def test_concurrent_admissions_across_separate_connections(self) -> None:
        limiters = [
            self.make_limiter(limit=60, window_seconds=60.0) for _ in range(4)
        ]
        errors = []

        def worker(index: int) -> None:
            try:
                for _ in range(50):
                    limiters[index].admit("v")
            except BaseException as exc:  # pragma: no cover - failure path
                errors.append(exc)

        threads = [
            threading.Thread(target=worker, args=(index,))
            for index in range(len(limiters))
        ]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join()

        self.assertEqual(errors, [])
        for limiter in limiters:
            self.assertEqual(limiter.count("v"), 60)
            self.assertFalse(limiter.admit("v").allowed)

    def test_reset_clears_one_visitor_or_the_whole_ledger(self) -> None:
        limiter = self.make_limiter(limit=60, window_seconds=60.0)
        limiter.admit("a")
        limiter.admit("b")
        limiter.reset("a")
        self.assertEqual(limiter.count("a"), 0)
        self.assertEqual(limiter.count("b"), 1)
        limiter.reset()
        self.assertEqual(limiter.count("b"), 0)

    def test_invalid_configuration_is_rejected(self) -> None:
        with self.assertRaises(ValueError):
            self.make_limiter(limit=0)
        with self.assertRaises(ValueError):
            self.make_limiter(window_seconds=0)

    def test_result_shape(self) -> None:
        result = self.make_limiter().admit("v")
        self.assertIsInstance(result, AdmissionResult)
        self.assertEqual(
            result,
            AdmissionResult(allowed=True, count=1, limit=60, retry_after=None),
        )

    def test_database_has_a_visitor_index(self) -> None:
        limiter = self.make_limiter()
        limiter.close()
        connection = sqlite3.connect(self.path)
        try:
            indexes = {
                row[1]
                for row in connection.execute(
                    "PRAGMA index_list(rate_limit_events)"
                ).fetchall()
            }
        finally:
            connection.close()
        self.assertIn("rate_limit_events_visitor_ts_idx", indexes)
        self.assertIn("rate_limit_events_visitor_request_idx", indexes)

