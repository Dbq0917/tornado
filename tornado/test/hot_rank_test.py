"""Contract tests for the rebuilt multi-machine hot-link ranking board.

This is the "rank group" for the hot-rank rebuild.  It encodes every
invariant from the task story as executable checks:

* several machines count the same link in separate durable shards and one
  locked merge folds them into a single atomically replaced cache;
* concurrent processes merging the same link never double count;
* restarting a machine continues from the persisted totals;
* the old line-based ``link number`` format is still readable, including
  tolerant separator/encoding handling and per-line error isolation;
* one corrupt shard/batch/file only wastes itself; the rest of the board
  still gets ranks;
* only the top ten are served; tied entries swap front/back on every
  display;
* redelivered batches/events are deduplicated and batches are applied in
  arrival (first-come) order, ignoring embedded day/sequence hints;
* the Tornado HTTP front door (``/rank`` and friends) and the CLI work
  end to end, including a real subprocess server restart.

The tests are plain ``unittest`` cases so they run under pytest,
``python -m unittest tornado.test.hot_rank_test`` and
``python -m tornado.test.runtests tornado.test.hot_rank_test``.
"""

from __future__ import annotations

import json
import os
import shutil
import socket
import subprocess
import sys
import tempfile
import time
import unittest
import urllib.error
import urllib.request
from pathlib import Path
from typing import Any

REPO_ROOT = Path(__file__).resolve().parents[2]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

import tornado.testing  # noqa: E402

from hot_rank import (  # noqa: E402
    Batch,
    BatchItem,
    HotRankStore,
    split_legacy_line,
    parse_legacy_text,
    read_legacy_file,
)
from hot_rank.web import make_app  # noqa: E402


HEADLINE = "https://hot.example.com/ai-headline"


# ---------------------------------------------------------------------------
# Small helpers
# ---------------------------------------------------------------------------


def free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


def http_request(
    method: str,
    url: str,
    body: Any = None,
    *,
    headers: dict[str, str] | None = None,
    timeout: float = 5.0,
) -> tuple[int, Any]:
    data = None
    request_headers = {"Accept": "application/json"}
    if headers:
        request_headers.update(headers)
    if body is not None:
        if isinstance(body, (bytes, str)):
            data = body if isinstance(body, bytes) else body.encode("utf-8")
        else:
            data = json.dumps(body, ensure_ascii=False).encode("utf-8")
            request_headers.setdefault("Content-Type", "application/json")
    request = urllib.request.Request(
        url, data=data, headers=request_headers, method=method
    )
    try:
        with urllib.request.urlopen(request, timeout=timeout) as response:
            raw = response.read().decode("utf-8")
            try:
                return response.status, json.loads(raw) if raw else None
            except json.JSONDecodeError:
                return response.status, raw
    except urllib.error.HTTPError as exc:
        with exc:
            raw = exc.read().decode("utf-8", errors="replace")
        try:
            return exc.code, json.loads(raw)
        except json.JSONDecodeError:
            return exc.code, raw


def wait_for_health(port: int, timeout: float = 40.0) -> dict[str, Any]:
    deadline = time.monotonic() + timeout
    last_error = "server never became healthy"
    while time.monotonic() < deadline:
        try:
            status, payload = http_request(
                "GET", f"http://127.0.0.1:{port}/healthz", timeout=3
            )
            if status == 200 and isinstance(payload, dict) and payload.get("ok") is True:
                return payload
            last_error = f"health status {status}: {payload!r}"
        except (urllib.error.URLError, OSError, TimeoutError) as exc:
            last_error = repr(exc)
        time.sleep(0.25)
    raise AssertionError(f"server on port {port} never became healthy: {last_error}")


def cli_environment() -> dict[str, str]:
    env = dict(os.environ)
    python_path = str(REPO_ROOT)
    if env.get("PYTHONPATH"):
        python_path += os.pathsep + env["PYTHONPATH"]
    env["PYTHONPATH"] = python_path
    return env


def run_hot_rank(
    *args: str, directory: str | Path, timeout: float = 60.0
) -> subprocess.CompletedProcess:
    return subprocess.run(
        [sys.executable, "-m", "hot_rank", "--dir", str(directory), *args],
        cwd=str(REPO_ROOT),
        env=cli_environment(),
        capture_output=True,
        text=True,
        timeout=timeout,
    )


class DemoServer:
    """A ``python -m hot_rank serve`` process with captured logs."""

    def __init__(self, directory: str | Path, port: int) -> None:
        self.directory = Path(directory)
        self.port = port
        self.base_url = f"http://127.0.0.1:{port}"
        self.log_path = self.directory / "server.log"
        self._log_handle = None
        self.process: subprocess.Popen | None = None

    def start(self) -> "DemoServer":
        self._log_handle = open(self.log_path, "wb")
        try:
            self.process = subprocess.Popen(
                [
                    sys.executable,
                    "-m",
                    "hot_rank",
                    "--dir",
                    str(self.directory),
                    "serve",
                    "--host",
                    "127.0.0.1",
                    "--port",
                    str(self.port),
                ],
                cwd=str(REPO_ROOT),
                env=cli_environment(),
                stdout=self._log_handle,
                stderr=subprocess.STDOUT,
            )
            wait_for_health(self.port)
        except BaseException:
            self.stop()
            raise
        return self

    def stop(self) -> None:
        if self.process is not None and self.process.poll() is None:
            self.process.terminate()
            try:
                self.process.wait(timeout=10)
            except subprocess.TimeoutExpired:
                self.process.kill()
                self.process.wait(timeout=10)
        if self._log_handle is not None:
            self._log_handle.close()
            self._log_handle = None

    def __enter__(self) -> "DemoServer":
        return self.start()

    def __exit__(self, exc_type, exc, tb) -> None:
        self.stop()


WORKER_RECORD_CODE = f"""
import os
import sys

sys.path.insert(0, {str(REPO_ROOT)!r})

from hot_rank import HotRankStore

directory = sys.argv[1]
worker = os.environ["HR_WORKER"]
store = HotRankStore(directory)
link = "https://mp.example/link"
for _ in range(5):
    store.record(link, 1, node="worker-" + worker)
    store.merge()
print("worker-" + worker + " done")
"""


WORKER_BATCH_CODE = f"""
import json
import sys

sys.path.insert(0, {str(REPO_ROOT)!r})

from hot_rank import HotRankStore
from hot_rank.models import Batch, BatchItem

directory = sys.argv[1]
store = HotRankStore(directory)
batch = Batch(
    batch_id="same-batch-id",
    node="workers",
    items=[BatchItem(link="https://mp.example/batch-link", delta=100)],
)
result = store.submit_batch(batch)
store.merge()
print(json.dumps({{"duplicate": result.duplicate, "seq": result.seq}}))
"""


WORKER_MERGE_ONLY_CODE = f"""
import sys

sys.path.insert(0, {str(REPO_ROOT)!r})

from hot_rank import HotRankStore

store = HotRankStore(sys.argv[1])
report = store.merge()
print("merged sources=%d skipped=%d" % (len(report.merged_sources), len(report.skipped)))
"""


# ---------------------------------------------------------------------------
# Legacy line format
# ---------------------------------------------------------------------------


class LegacyLineFormatTests(unittest.TestCase):
    def test_split_accepts_every_legacy_suffix_shape(self) -> None:
        cases = [
            ("https://a.example/x 10", ("https://a.example/x", 10)),
            ("https://a.example/y\t3", ("https://a.example/y", 3)),
            ("https://a.example/z,12", ("https://a.example/z", 12)),
            ("https://a.example/p;7", ("https://a.example/p", 7)),
            ("https://a.example/q|9", ("https://a.example/q", 9)),
            ("https://a.example/r (14)", ("https://a.example/r", 14)),
            ("https://a.example/s#21", ("https://a.example/s", 21)),
            ("https://a.example/t22", ("https://a.example/t", 22)),
            ("https://a.example/u +5", ("https://a.example/u", 5)),
        ]
        for line, expected in cases:
            with self.subTest(line=line):
                self.assertEqual(split_legacy_line(line), expected)

    def test_url_port_is_not_a_trailing_count(self) -> None:
        self.assertIsNone(split_legacy_line("http://host.example:8080/path"))
        self.assertIsNone(split_legacy_line("   "))

    def test_parse_collects_good_records_and_bad_lines(self) -> None:
        text = (
            "# old board export\n"
            "https://legacy.example/a 20\n"
            "这一行没有数字后缀\n"
            "https://legacy.example/b\t11\n"
            "\n"
            "// another comment\n"
        )
        result = parse_legacy_text(text)
        self.assertEqual([(r.link, r.count) for r in result.records], [
            ("https://legacy.example/a", 20),
            ("https://legacy.example/b", 11),
        ])
        self.assertEqual(len(result.errors), 1)
        self.assertEqual(result.errors[0].lineno, 3)
        self.assertIn("cannot split", result.errors[0].reason)

    def test_duplicate_legacy_lines_sum(self) -> None:
        result = parse_legacy_text("https://legacy.example/a 2\nhttps://legacy.example/a 3\n")
        self.assertEqual(result.counts, {"https://legacy.example/a": 5})

    def test_read_legacy_file_tolerates_bom_and_gbk(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            bom_path = Path(directory) / "bom.txt"
            bom_path.write_bytes(
                b"\xef\xbb\xbfhttps://legacy.example/bom 4\n"
            )
            parsed = read_legacy_file(bom_path)
            self.assertEqual(parsed.counts["https://legacy.example/bom"], 4)

            gbk_path = Path(directory) / "gbk.txt"
            gbk_path.write_bytes(
                "# \xb5\xbe\xb9\xca\xb0\xef\xb5\xa3\n"
                "https://legacy.example/gbk 6\n".encode("gb18030")
            )
            parsed_gbk = read_legacy_file(gbk_path)
            self.assertEqual(parsed_gbk.counts["https://legacy.example/gbk"], 6)

    def test_import_legacy_file_merges_and_keeps_error_report(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            store = HotRankStore(directory)
            legacy_path = Path(directory) / "old_rank.txt"
            legacy_path.write_text(
                "https://legacy.example/classic-1 20\n"
                "https://legacy.example/classic-2,11\n"
                "not a rank line\n",
                encoding="utf-8",
            )
            result = store.import_legacy_file(legacy_path, source_id="old-system")
            self.assertEqual(len(result.records), 2)
            self.assertEqual(len(result.errors), 1)
            self.assertEqual(store.get("https://legacy.example/classic-1")["count"], 20)
            self.assertEqual(store.get("https://legacy.example/classic-2")["count"], 11)
            self.assertIsNotNone(result.report)
            self.assertEqual(result.report.entries, 2)


# ---------------------------------------------------------------------------
# Multi-machine shards and the single merged cache
# ---------------------------------------------------------------------------


class MultiMachineMergeTests(unittest.TestCase):
    def test_jia_ten_and_yi_three_merge_to_thirteen(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            store = HotRankStore(directory)
            store.record(HEADLINE, 10, node="machine-jia")
            store.record(HEADLINE, 3, node="machine-yi")

            self.assertTrue((Path(directory) / "nodes" / "machine-jia.json").exists())
            report = store.merge()

            self.assertEqual(report.skipped, [])
            entry = store.get(HEADLINE)
            self.assertIsNotNone(entry)
            self.assertEqual(entry["count"], 13)
            self.assertEqual(
                entry["sources"], {"machine-jia": 10, "machine-yi": 3}
            )
            cache = json.loads((Path(directory) / "cache.json").read_text("utf-8"))
            self.assertEqual(cache["format"], "hot-rank-cache")
            self.assertEqual(cache["entries"][HEADLINE]["count"], 13)

    def test_repeated_merge_is_idempotent(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            store = HotRankStore(directory)
            store.record(HEADLINE, 10, node="machine-jia")
            store.record(HEADLINE, 3, node="machine-yi")
            store.merge()
            second = store.merge()
            third_store = HotRankStore(directory)
            third_report = third_store.merge()

            self.assertEqual(store.get(HEADLINE)["count"], 13)
            self.assertEqual(third_store.get(HEADLINE)["count"], 13)
            self.assertEqual(second.changed, {})
            self.assertEqual(third_report.changed, {})

    def test_restart_continues_from_original_totals(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            store = HotRankStore(directory)
            store.record(HEADLINE, 10, node="machine-jia")
            store.record(HEADLINE, 3, node="machine-yi")
            store.merge()

            restarted = HotRankStore(directory)
            rows = restarted.rankings(10)
            self.assertEqual(rows[0].link, HEADLINE)
            self.assertEqual(rows[0].count, 13)

            # The restarted machine keeps counting its own shard and the
            # next merge adds only the new delta on top of the old total.
            restarted.record(HEADLINE, 2, node="machine-jia")
            restarted.merge()
            self.assertEqual(restarted.get(HEADLINE)["count"], 15)

    def test_corrupt_shard_is_isolated_but_others_keep_ranks(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            store = HotRankStore(directory)
            store.record("https://good.example/a", 5, node="good-machine")
            store.record("https://good.example/b", 2, node="other-machine")
            nodes = Path(directory) / "nodes"
            (nodes / "broken-machine.json").write_text(
                '{"node": "broken", "counts": {not json', encoding="utf-8"
            )
            (nodes / "wrong-shape.json").write_text('{"unexpected": true}', encoding="utf-8")

            report = store.merge()

            skipped_names = [Path(item.source).name for item in report.skipped]
            self.assertIn("broken-machine.json", skipped_names)
            self.assertIn("wrong-shape.json", skipped_names)
            self.assertEqual(len(report.skipped), 2)
            self.assertTrue(all(item.kind == "node_shard" for item in report.skipped))

            rows = store.rankings(10)
            links = {row.link: row.count for row in rows}
            self.assertEqual(links["https://good.example/a"], 5)
            self.assertEqual(links["https://good.example/b"], 2)
            self.assertEqual([row.rank for row in rows], [1, 2])

    def test_corrupt_batch_is_dead_and_good_batch_still_applies(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            store = HotRankStore(directory)
            bad = store.submit_batch(Batch(
                batch_id="bad-batch",
                items=[BatchItem(link="https://bad.example/x", delta=9)],
            ))
            good = store.submit_batch(Batch(
                batch_id="good-batch",
                items=[BatchItem(link="https://good.example/g", delta=4)],
            ))
            self.assertTrue(Path(bad.path).exists())
            Path(bad.path).write_text("{this is not json", encoding="utf-8")

            report = store.merge()

            self.assertEqual([item.kind for item in report.skipped], ["batch"])
            self.assertIn("bad-batch", HotRankStore(directory).snapshot()["dead_batches"])
            self.assertEqual(store.get("https://good.example/g")["count"], 4)
            self.assertIsNone(store.get("https://bad.example/x"))

            # The dead batch is not retried on later merges.
            second = store.merge()
            self.assertEqual(second.applied_batches, [])
            self.assertEqual(second.skipped, [])
            self.assertEqual(store.get("https://good.example/g")["count"], 4)

    def test_corrupt_main_cache_is_quarantined_and_rebuilt(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            store = HotRankStore(directory)
            store.record(HEADLINE, 10, node="machine-jia")
            store.record(HEADLINE, 3, node="machine-yi")
            store.merge()

            cache_path = Path(directory) / "cache.json"
            cache_path.write_text("<<<mouldy cache>>>", encoding="utf-8")

            recovered = HotRankStore(directory)
            quarantine = list((Path(directory) / "quarantine").glob("cache.*.bad"))
            self.assertEqual(len(quarantine), 1)
            self.assertIsNone(recovered.get(HEADLINE))

            report = recovered.merge()
            self.assertIn("node:machine-jia", report.merged_sources)
            self.assertEqual(recovered.get(HEADLINE)["count"], 13)

    def test_merge_directory_mixes_shards_and_legacy_files(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            source = Path(directory) / "incoming"
            source.mkdir()
            (source / "shard.json").write_text(
                json.dumps({"counts": {"https://dir.example/a": 7}}), encoding="utf-8"
            )
            (source / "old.txt").write_text(
                "https://dir.example/b 3\n坏行\n", encoding="utf-8"
            )
            (source / "rotten.json").write_text("{bad", encoding="utf-8")

            store = HotRankStore(Path(directory) / "cache-home")
            report = store.merge_directory(source)

            self.assertEqual(store.get("https://dir.example/a")["count"], 7)
            self.assertEqual(store.get("https://dir.example/b")["count"], 3)
            names = [Path(item.source).name for item in report.skipped]
            self.assertIn("rotten.json", names)
            self.assertTrue(any(item.kind == "legacy_lines" for item in report.skipped))

    def test_merge_lands_one_cache_document_without_temp_leftovers(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            store = HotRankStore(directory)
            store.record("https://x.example/1", 1, node="n")
            store.merge()
            names = [path.name for path in Path(directory).iterdir()]
            self.assertIn("cache.json", names)
            self.assertIn("cache.lock", names)
            self.assertFalse([name for name in names if name.startswith(".cache.json.tmp-")])
            json.loads((Path(directory) / "cache.json").read_text("utf-8"))


# ---------------------------------------------------------------------------
# Top ten and tie alternation
# ---------------------------------------------------------------------------


class TopTenAndTieTests(unittest.TestCase):
    def test_only_top_ten_are_returned_with_sequential_ranks(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            store = HotRankStore(directory)
            for index in range(12, 0, -1):
                store.add(f"https://top.example/link-{index:02d}", index)

            rows = store.rankings()

            self.assertEqual(len(rows), 10)
            self.assertEqual([row.rank for row in rows], list(range(1, 11)))
            self.assertEqual([row.count for row in rows], list(range(12, 2, -1)))
            self.assertEqual(rows[0].link, "https://top.example/link-12")
            self.assertNotIn(
                "https://top.example/link-01", [row.link for row in rows]
            )

    def test_tied_pair_swaps_front_and_back_on_each_display(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            store = HotRankStore(directory)
            first = "https://tie.example/first-seen"
            second = "https://tie.example/second-seen"
            store.add(first, 9)
            store.add(second, 9)

            first_call = [row.link for row in store.rankings(10)]
            second_call = [row.link for row in store.rankings(10)]
            third_call = [row.link for row in store.rankings(10)]

            self.assertEqual(first_call, [first, second])
            self.assertEqual(second_call, [second, first])
            self.assertEqual(third_call, [first, second])
            self.assertEqual(store.get(first)["count"], 9)
            self.assertEqual(store.get(second)["count"], 9)

    def test_tie_orientation_resets_for_a_fresh_store_process(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            store = HotRankStore(directory)
            store.add("https://tie.example/a", 9)
            store.add("https://tie.example/b", 9)
            store.rankings()  # toggle the in-memory parity on this instance
            fresh = HotRankStore(directory)
            self.assertEqual(
                [row.link for row in fresh.rankings()],
                ["https://tie.example/a", "https://tie.example/b"],
            )

    def test_rank_payload_is_json_ready(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            store = HotRankStore(directory)
            store.add("https://payload.example/a", 1)
            payload = store.rank_payload()
            self.assertTrue(payload["ok"])
            self.assertEqual(payload["limit"], 10)
            self.assertEqual(payload["count"], 1)
            self.assertEqual(set(payload["ranks"][0]), {"rank", "link", "count", "seq", "sources"})


# ---------------------------------------------------------------------------
# Daily batches: arrival order, batching and dedup
# ---------------------------------------------------------------------------


class BatchOrderingAndDedupTests(unittest.TestCase):
    def test_arrival_order_beats_embedded_day_hint(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            store = HotRankStore(directory)
            # Submitted first even though its embedded day is later.
            store.submit_batch(Batch(
                batch_id="arrived-first-day-later",
                day="2026-12-09",
                items=[BatchItem(link="https://order.example/alpha", delta=5)],
            ))
            # Submitted second with an earlier embedded day.
            store.submit_batch(Batch(
                batch_id="arrived-second-day-earlier",
                day="2026-12-01",
                items=[BatchItem(link="https://order.example/beta", delta=5)],
            ))
            report = store.merge()

            self.assertEqual(
                report.applied_batches,
                ["arrived-first-day-later", "arrived-second-day-earlier"],
            )
            first_display = [row.link for row in store.rankings()]
            second_display = [row.link for row in store.rankings()]
            self.assertEqual(
                first_display,
                ["https://order.example/alpha", "https://order.example/beta"],
            )
            self.assertEqual(
                second_display,
                ["https://order.example/beta", "https://order.example/alpha"],
            )

    def test_same_batch_id_redelivery_is_duplicate_and_applies_once(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            store = HotRankStore(directory)
            batch = Batch(
                batch_id="retry-batch",
                items=[BatchItem(link="https://dedup.example/link", delta=7)],
            )
            first = store.submit_batch(batch)
            second = store.submit_batch(batch)

            self.assertFalse(first.duplicate)
            self.assertTrue(second.duplicate)
            self.assertEqual(first.seq, second.seq)

            report = store.merge()
            self.assertEqual(report.applied_batches, ["retry-batch"])
            self.assertEqual(store.get("https://dedup.example/link")["count"], 7)

            store.merge()
            self.assertEqual(store.get("https://dedup.example/link")["count"], 7)

    def test_repeated_links_inside_one_batch_are_aggregated(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            store = HotRankStore(directory)
            store.submit_batch(Batch(
                batch_id="aggregate-batch",
                items=[
                    BatchItem(link="https://batch.example/same", delta=2),
                    BatchItem(link="https://batch.example/same", delta=3),
                ],
            ))
            store.merge()
            self.assertEqual(store.get("https://batch.example/same")["count"], 5)

    def test_event_id_redelivery_in_new_batch_counts_once(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            store = HotRankStore(directory)
            store.submit_batch(Batch(
                batch_id="events-1",
                items=[
                    BatchItem(link="https://event.example/x", delta=1, event_id="evt-1"),
                    BatchItem(link="https://event.example/x", delta=2),
                ],
            ))
            first_report = store.merge()
            self.assertEqual(store.get("https://event.example/x")["count"], 3)
            self.assertEqual(first_report.deduped_events, 0)

            store.submit_batch(Batch(
                batch_id="events-2",
                items=[
                    BatchItem(link="https://event.example/x", delta=5, event_id="evt-1"),
                    BatchItem(link="https://event.example/y", delta=3, event_id="evt-2"),
                ],
            ))
            second_report = store.merge()
            self.assertEqual(second_report.deduped_events, 1)
            self.assertEqual(store.get("https://event.example/x")["count"], 3)
            self.assertEqual(store.get("https://event.example/y")["count"], 3)

            persisted = HotRankStore(directory).snapshot()
            self.assertIn("evt-1", persisted["seen_events"])
            self.assertIn("evt-2", persisted["seen_events"])

    def test_duplicate_event_id_within_one_batch_counts_once(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            store = HotRankStore(directory)
            store.submit_batch(Batch(
                batch_id="same-event-in-batch",
                items=[
                    BatchItem(link="https://event.example/z", delta=4, event_id="evt-z"),
                    BatchItem(link="https://event.example/z", delta=4, event_id="evt-z"),
                ],
            ))
            merge_report = store.merge()
            self.assertEqual(merge_report.deduped_events, 1)
            self.assertEqual(store.get("https://event.example/z")["count"], 4)

    def test_orphan_batch_file_is_recovered_from_disk(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            store = HotRankStore(directory)
            orphan = Batch(
                batch_id="orphan-batch",
                items=[BatchItem(link="https://orphan.example/o", delta=6)],
            )
            batch_path = Path(directory) / "batches" / "orphan-batch.json"
            batch_path.parent.mkdir(parents=True, exist_ok=True)
            batch_path.write_text(json.dumps(orphan.to_dict()), encoding="utf-8")

            report = store.merge()
            self.assertIn("orphan-batch", report.applied_batches)
            self.assertEqual(store.get("https://orphan.example/o")["count"], 6)


# ---------------------------------------------------------------------------
# Tornado HTTP front door
# ---------------------------------------------------------------------------


class HttpRankApiTests(tornado.testing.AsyncHTTPTestCase):
    def get_app(self):
        self.tmpdir = tempfile.mkdtemp(prefix="hr-http-")
        self.addCleanup(shutil.rmtree, self.tmpdir, True)
        self.store = HotRankStore(self.tmpdir)
        return make_app(store=self.store)

    def test_health_and_server_rendered_index(self) -> None:
        response = self.fetch("/healthz")
        self.assertEqual(response.code, 200)
        payload = json.loads(response.body)
        self.assertTrue(payload["ok"])
        self.assertEqual(payload["service"], "hot_rank")

        index = self.fetch("/")
        self.assertEqual(index.code, 200)
        body = index.body.decode("utf-8")
        self.assertIn("热门榜", body)
        self.assertIn("/rank", body)

    def test_rank_endpoint_returns_top_ten_json(self) -> None:
        for index in range(12, 0, -1):
            self.store.add(f"https://http.example/link-{index:02d}", index)

        response = self.fetch("/rank")
        self.assertEqual(response.code, 200)
        payload = json.loads(response.body)
        self.assertTrue(payload["ok"])
        self.assertEqual(payload["limit"], 10)
        self.assertEqual(len(payload["ranks"]), 10)
        self.assertEqual(payload["ranks"][0]["count"], 12)
        self.assertEqual(payload["ranks"][0]["rank"], 1)

        alias = self.fetch("/api/rank")
        self.assertEqual(alias.code, 200)
        self.assertEqual(len(json.loads(alias.body)["ranks"]), 10)

    def test_rank_ties_swap_between_http_requests(self) -> None:
        first = "https://http-tie.example/a"
        second = "https://http-tie.example/b"
        self.store.add(first, 9)
        self.store.add(second, 9)

        r1 = json.loads(self.fetch("/rank").body)["ranks"]
        r2 = json.loads(self.fetch("/rank").body)["ranks"]
        r3 = json.loads(self.fetch("/rank").body)["ranks"]
        self.assertEqual([row["link"] for row in r1], [first, second])
        self.assertEqual([row["link"] for row in r2], [second, first])
        self.assertEqual([row["link"] for row in r3], [first, second])

    def test_rank_limit_is_clamped_and_validated(self) -> None:
        for index in range(12, 0, -1):
            self.store.add(f"https://limit.example/link-{index:02d}", index)

        oversized = json.loads(self.fetch("/rank?limit=100").body)
        self.assertEqual(len(oversized["ranks"]), 10)

        small = json.loads(self.fetch("/rank?limit=3").body)
        self.assertEqual(len(small["ranks"]), 3)

        bad = self.fetch("/rank?limit=abc")
        self.assertEqual(bad.code, 400)
        self.assertFalse(json.loads(bad.body)["ok"])

        zero = self.fetch("/rank?limit=0")
        self.assertEqual(zero.code, 400)

    def test_track_direct_shard_and_merge_flow(self) -> None:
        direct = self.fetch(
            "/track",
            method="POST",
            body=json.dumps({"link": "https://track.example/direct", "count": 5}),
            headers={"Content-Type": "application/json"},
        )
        self.assertEqual(direct.code, 200, direct.body)
        direct_payload = json.loads(direct.body)
        self.assertEqual(direct_payload["accepted"], 1)
        self.assertEqual(direct_payload["results"][0]["mode"], "cache")

        rank = json.loads(self.fetch("/rank").body)
        self.assertEqual(rank["ranks"][0]["link"], "https://track.example/direct")
        self.assertEqual(rank["ranks"][0]["count"], 5)

        shard = self.fetch(
            "/track",
            method="POST",
            body=json.dumps({
                "link": "https://track.example/machine",
                "count": 3,
                "node": "machine-jia",
            }),
            headers={"Content-Type": "application/json"},
        )
        self.assertEqual(shard.code, 200, shard.body)
        shard_payload = json.loads(shard.body)
        self.assertEqual(shard_payload["results"][0]["mode"], "node_shard")
        self.assertEqual(shard_payload["results"][0]["node_total"], 3)

        # Node shards are not on the board until a merge folds them in.
        before = json.loads(self.fetch("/rank").body)
        self.assertNotIn(
            "https://track.example/machine",
            [row["link"] for row in before["ranks"]],
        )

        merged = self.fetch("/merge", method="POST", body="")
        self.assertEqual(merged.code, 200, merged.body)
        after = json.loads(self.fetch("/rank").body)
        machine_row = next(
            row for row in after["ranks"]
            if row["link"] == "https://track.example/machine"
        )
        self.assertEqual(machine_row["count"], 3)
        self.assertEqual(machine_row["sources"], {"machine-jia": 3})

        batch_events = self.fetch(
            "/track",
            method="POST",
            body=json.dumps({"items": [
                {"link": "https://track.example/bulk-1", "count": 1},
                {"url": "https://track.example/bulk-2", "n": 2},
            ]}),
            headers={"Content-Type": "application/json"},
        )
        self.assertEqual(batch_events.code, 200, batch_events.body)
        self.assertEqual(json.loads(batch_events.body)["accepted"], 2)

    def test_batch_endpoint_stages_dedups_and_merges(self) -> None:
        first = self.fetch(
            "/batch",
            method="POST",
            body=json.dumps({
                "batch_id": "http-batch-1",
                "items": [{"link": "https://http-batch.example/a", "delta": 4}],
            }),
            headers={"Content-Type": "application/json"},
        )
        self.assertEqual(first.code, 200, first.body)
        first_payload = json.loads(first.body)
        self.assertFalse(first_payload["submitted"][0]["duplicate"])
        self.assertIsNone(first_payload["merge"])

        pending = json.loads(self.fetch("/rank").body)
        self.assertNotIn(
            "https://http-batch.example/a", [row["link"] for row in pending["ranks"]]
        )

        redelivery = self.fetch(
            "/batch",
            method="POST",
            body=json.dumps({
                "batch_id": "http-batch-1",
                "items": [{"link": "https://http-batch.example/a", "delta": 4}],
                "merge": True,
            }),
            headers={"Content-Type": "application/json"},
        )
        self.assertEqual(redelivery.code, 200, redelivery.body)
        redelivery_payload = json.loads(redelivery.body)
        self.assertTrue(redelivery_payload["submitted"][0]["duplicate"])
        self.assertIn("http-batch-1", redelivery_payload["merge"]["applied_batches"])

        rank = json.loads(self.fetch("/rank").body)
        row = next(row for row in rank["ranks"] if row["link"] == "https://http-batch.example/a")
        self.assertEqual(row["count"], 4)

    def test_import_legacy_endpoint_accepts_text_and_json(self) -> None:
        raw = "https://legacy-http.example/a 7\n这一行坏掉\nhttps://legacy-http.example/b\t2\n"
        response = self.fetch(
            "/import-legacy",
            method="POST",
            body=raw,
            headers={"Content-Type": "text/plain; charset=utf-8"},
        )
        self.assertEqual(response.code, 200, response.body)
        payload = json.loads(response.body)
        self.assertEqual(payload["record_count"], 2)
        self.assertEqual(payload["error_count"], 1)

        rank = json.loads(self.fetch("/rank").body)
        counts = {row["link"]: row["count"] for row in rank["ranks"]}
        self.assertEqual(counts["https://legacy-http.example/a"], 7)
        self.assertEqual(counts["https://legacy-http.example/b"], 2)

        json_response = self.fetch(
            "/import-legacy?source_id=json-legacy",
            method="POST",
            body=json.dumps({"text": "https://legacy-json.example/c,5\n"}),
            headers={"Content-Type": "application/json"},
        )
        self.assertEqual(json_response.code, 200, json_response.body)
        self.assertEqual(json.loads(json_response.body)["record_count"], 1)

    def test_bad_bodies_return_400_not_500(self) -> None:
        bad_json = self.fetch(
            "/track", method="POST", body="{not json",
            headers={"Content-Type": "application/json"},
        )
        self.assertEqual(bad_json.code, 400)

        missing_link = self.fetch(
            "/track", method="POST", body=json.dumps({"count": 1}),
            headers={"Content-Type": "application/json"},
        )
        self.assertEqual(missing_link.code, 400)

        bad_batch = self.fetch(
            "/batch", method="POST",
            body=json.dumps({"batch_id": "x", "items": []}),
            headers={"Content-Type": "application/json"},
        )
        self.assertEqual(bad_batch.code, 400)

        bad_delta = self.fetch(
            "/track", method="POST",
            body=json.dumps({"link": "https://bad.example", "count": -3}),
            headers={"Content-Type": "application/json"},
        )
        self.assertEqual(bad_delta.code, 400)


# ---------------------------------------------------------------------------
# CLI and real subprocess server restart
# ---------------------------------------------------------------------------


class CliCommandTests(unittest.TestCase):
    def test_record_merge_rank_json_lifecycle(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            jia = run_hot_rank(
                "record", "--link", HEADLINE, "--count", "10", "--node", "machine-jia",
                directory=directory,
            )
            self.assertEqual(jia.returncode, 0, jia.stderr)
            self.assertEqual(json.loads(jia.stdout)["node_total"], 10)

            yi = run_hot_rank(
                "record", "--link", HEADLINE, "--count", "3", "--node", "machine-yi",
                directory=directory,
            )
            self.assertEqual(yi.returncode, 0, yi.stderr)

            merged = run_hot_rank("merge", directory=directory)
            self.assertEqual(merged.returncode, 0, merged.stderr)
            self.assertIn("machine-jia", merged.stdout)

            ranked = run_hot_rank("rank", "--json", directory=directory)
            self.assertEqual(ranked.returncode, 0, ranked.stderr)
            payload = json.loads(ranked.stdout)
            top = payload["ranks"][0]
            self.assertEqual(top["link"], HEADLINE)
            self.assertEqual(top["count"], 13)

            text_rank = run_hot_rank("rank", directory=directory)
            self.assertEqual(text_rank.returncode, 0, text_rank.stderr)
            self.assertIn("13", text_rank.stdout)
            self.assertIn("ai-headline", text_rank.stdout)

    def test_demo_command_seeds_full_scenario(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            result = run_hot_rank("demo", directory=directory)
            self.assertEqual(result.returncode, 0, result.stderr)
            info = json.loads(result.stdout)
            self.assertEqual(info["headline"]["merged"]["count"], 13)
            self.assertEqual(info["legacy"]["records"], 3)
            self.assertEqual(info["legacy"]["errors"], 2)
            self.assertEqual(len(info["rank"]), 10)

            ranked = run_hot_rank("rank", "--json", directory=directory)
            payload = json.loads(ranked.stdout)
            self.assertEqual(
                payload["ranks"][0]["link"], "https://legacy.example.com/classic-1"
            )
            self.assertEqual(payload["ranks"][0]["count"], 20)

    def test_import_legacy_and_submit_batch_cli(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            legacy = Path(directory) / "old.txt"
            legacy.write_text("https://cli-legacy.example/a 8\n坏行\n", encoding="utf-8")
            imported = run_hot_rank(
                "import-legacy", "--file", str(legacy), "--source-id", "cli-old",
                directory=directory,
            )
            self.assertEqual(imported.returncode, 0, imported.stderr)
            report = json.loads(imported.stdout)
            self.assertEqual(report["record_count"], 1)
            self.assertEqual(report["error_count"], 1)

            batch_file = Path(directory) / "day-batch.json"
            batch_file.write_text(json.dumps({
                "batch_id": "cli-day-batch",
                "day": "2026-12-07",
                "items": [{"link": "https://cli-batch.example/b", "delta": 6}],
            }), encoding="utf-8")
            submitted = run_hot_rank(
                "submit-batch", "--file", str(batch_file), "--merge", directory=directory,
            )
            self.assertEqual(submitted.returncode, 0, submitted.stderr)
            submission = json.loads(submitted.stdout)
            self.assertFalse(submission["submission"]["duplicate"])

            ranked = run_hot_rank("rank", "--json", directory=directory)
            counts = {row["link"]: row["count"] for row in json.loads(ranked.stdout)["ranks"]}
            self.assertEqual(counts["https://cli-legacy.example/a"], 8)
            self.assertEqual(counts["https://cli-batch.example/b"], 6)

    def test_rank_on_empty_directory_reports_empty_board(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            result = run_hot_rank("rank", directory=directory)
            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertIn("榜单为空", result.stdout)


class SubprocessServerRestartTests(unittest.TestCase):
    def test_server_serves_swap_and_survives_restart(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            seeded = run_hot_rank("demo", directory=directory)
            self.assertEqual(seeded.returncode, 0, seeded.stderr)

            port_one = free_port()
            with DemoServer(directory, port_one) as server:
                status, health = http_request("GET", f"{server.base_url}/healthz")
                self.assertEqual(status, 200)
                self.assertTrue(health["ok"])

                status, first = http_request("GET", f"{server.base_url}/rank")
                self.assertEqual(status, 200)
                first_names = [row["link"].split("/")[-1] for row in first["ranks"]]
                self.assertEqual(first_names[4:6], ["link-c", "link-e"])

                status, second = http_request("GET", f"{server.base_url}/rank")
                self.assertEqual(status, 200)
                second_names = [row["link"].split("/")[-1] for row in second["ranks"]]
                self.assertEqual(second_names[4:6], ["link-e", "link-c"])

                status, posted = http_request(
                    "POST",
                    f"{server.base_url}/track",
                    body={"link": "https://restart.example/persist", "count": 42},
                )
                self.assertEqual(status, 200, posted)

            # The `with` block stopped the first process; restart on a new
            # port against the same cache directory.
            port_two = free_port()
            with DemoServer(directory, port_two) as server_two:
                wait_for_health(server_two.port)
                status, board = http_request("GET", f"{server_two.base_url}/rank")
                self.assertEqual(status, 200)
                by_link = {row["link"]: row for row in board["ranks"]}
                self.assertEqual(
                    by_link["https://restart.example/persist"]["count"], 42
                )
                self.assertEqual(
                    by_link["https://legacy.example.com/classic-1"]["count"], 20
                )
                # A fresh server process resets the display parity.
                fresh_names = [row["link"].split("/")[-1] for row in board["ranks"]]
                c_index = fresh_names.index("link-c")
                e_index = fresh_names.index("link-e")
                self.assertEqual(e_index, c_index + 1)


# ---------------------------------------------------------------------------
# Cross-process convergence
# ---------------------------------------------------------------------------


class CrossProcessMergeTests(unittest.TestCase):
    def _run_workers(
        self, code: str, directory: str, count: int, env_key: str
    ) -> list[subprocess.Popen]:
        processes = []
        for index in range(count):
            env = cli_environment()
            env[env_key] = str(index)
            processes.append(subprocess.Popen(
                [sys.executable, "-c", code, directory],
                cwd=str(REPO_ROOT),
                env=env,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                text=True,
            ))
        return processes

    def test_four_processes_merge_same_link_without_double_count(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            processes = self._run_workers(WORKER_RECORD_CODE, directory, 4, "HR_WORKER")
            outputs = []
            for process in processes:
                stdout, stderr = process.communicate(timeout=120)
                outputs.append((process.returncode, stdout, stderr))
            for returncode, stdout, stderr in outputs:
                self.assertEqual(returncode, 0, stderr or stdout)

            # Final in-process merge folds any delta still pending.
            store = HotRankStore(directory)
            report = store.merge()
            self.assertEqual(report.skipped, [])
            entry = store.get("https://mp.example/link")
            self.assertEqual(entry["count"], 20)
            self.assertEqual(sum(entry["sources"].values()), 20)
            for worker in range(4):
                self.assertEqual(entry["sources"][f"worker-{worker}"], 5)

    def test_same_batch_id_from_six_processes_applies_once(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            processes = self._run_workers(WORKER_BATCH_CODE, directory, 6, "HR_UNUSED")
            duplicate_flags = []
            for process in processes:
                stdout, stderr = process.communicate(timeout=120)
                self.assertEqual(process.returncode, 0, stderr or stdout)
                try:
                    duplicate_flags.append(json.loads(stdout.strip().splitlines()[-1])["duplicate"])
                except (json.JSONDecodeError, IndexError):
                    self.fail(f"worker produced no JSON: {stdout!r} {stderr!r}")

            self.assertEqual(sum(1 for flag in duplicate_flags if not flag), 1)
            self.assertEqual(sum(1 for flag in duplicate_flags if flag), 5)

            store = HotRankStore(directory)
            store.merge()
            entry = store.get("https://mp.example/batch-link")
            self.assertEqual(entry["count"], 100)
            cache = store.snapshot()
            self.assertEqual(cache["applied_batches"].count("same-batch-id"), 1)

    def test_five_processes_merge_same_shards_together(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            seed = HotRankStore(directory)
            seed.record(HEADLINE, 10, node="machine-jia")
            seed.record(HEADLINE, 3, node="machine-yi")

            processes = []
            for _ in range(5):
                processes.append(subprocess.Popen(
                    [sys.executable, "-c", WORKER_MERGE_ONLY_CODE, directory],
                    cwd=str(REPO_ROOT),
                    env=cli_environment(),
                    stdout=subprocess.PIPE,
                    stderr=subprocess.PIPE,
                    text=True,
                ))
            for process in processes:
                stdout, stderr = process.communicate(timeout=120)
                self.assertEqual(process.returncode, 0, stderr or stdout)

            store = HotRankStore(directory)
            report = store.merge()
            self.assertEqual(report.skipped, [])
            entry = store.get(HEADLINE)
            self.assertEqual(entry["count"], 13)
            self.assertEqual(
                entry["sources"], {"machine-jia": 10, "machine-yi": 3}
            )


if __name__ == "__main__":
    unittest.main(verbosity=2)
