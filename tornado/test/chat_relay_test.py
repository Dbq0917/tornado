"""Contract tests for the ``chat_relay`` reliable chat chain.

These tests encode every guarantee in the task story:

* reconnect after a signal gap backfills all missed messages (the six
  messages from the garage outage) despite a brand-new link id;
* duplicates (idempotent producers and overlapping redelivery) appear once;
* sequences are gapless and delivery is strict FIFO with no jump queue;
* a service restart on the same directory resumes at the persisted
  cursor instead of replaying from the start (including a real subprocess
  restart over HTTP);
* the old line-based ``seq + content`` storage is read across encodings
  and shapes, with defaults for missing fields and one-shot migration;
* a half-written / corrupt record is discarded alone and never blocks the
  records after it.

Plain ``unittest`` so it runs under pytest, ``python -m unittest`` and
``python -m tornado.test.runtests``.
"""

from __future__ import annotations

import contextlib
import io
import json
import os
import socket
import subprocess
import sys
import tempfile
import threading
import time
import unittest
import urllib.error
import urllib.request
from pathlib import Path
from typing import Any

REPO_ROOT = Path(__file__).resolve().parents[2]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

import tornado.gen  # noqa: E402
from tornado.testing import AsyncHTTPTestCase, gen_test  # noqa: E402
from tornado.websocket import websocket_connect  # noqa: E402

from chat_relay import (  # noqa: E402
    ChatRelay,
    OrderedInbox,
    dedupe_messages,
    import_legacy_file,
    read_legacy_file,
)
from chat_relay.cli import main as cli_main  # noqa: E402
from chat_relay.demo import DEMO_TICKET, OUTAGE_MESSAGES, seed_demo  # noqa: E402
from chat_relay.journal import read_snapshot  # noqa: E402
from chat_relay.models import Message  # noqa: E402
from chat_relay.web import make_app  # noqa: E402


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


def http_request(
    method: str,
    url: str,
    body: dict[str, Any] | None = None,
    timeout: float = 5.0,
) -> tuple[int, Any]:
    data = None
    headers = {"Accept": "application/json"}
    if body is not None:
        data = json.dumps(body, ensure_ascii=False).encode("utf-8")
        headers["Content-Type"] = "application/json"
    request = urllib.request.Request(url, data=data, headers=headers, method=method)
    try:
        with urllib.request.urlopen(request, timeout=timeout) as response:
            raw = response.read().decode("utf-8")
            return response.status, (json.loads(raw) if raw else None)
    except urllib.error.HTTPError as exc:
        with exc:
            raw = exc.read().decode("utf-8", errors="replace")
        try:
            return exc.code, json.loads(raw)
        except json.JSONDecodeError:
            return exc.code, raw


def wait_for_health(port: int, timeout: float = 40.0) -> dict[str, Any]:
    deadline = time.monotonic() + timeout
    last_error = ""
    while time.monotonic() < deadline:
        try:
            status, payload = http_request("GET", f"http://127.0.0.1:{port}/healthz", timeout=3)
            if status == 200 and isinstance(payload, dict) and payload.get("ok") is True:
                return payload
            last_error = f"status={status} payload={payload!r}"
        except (urllib.error.URLError, OSError, TimeoutError) as exc:
            last_error = repr(exc)
        time.sleep(0.2)
    raise AssertionError(f"server on port {port} never became healthy: {last_error}")


def server_env() -> dict[str, str]:
    env = os.environ.copy()
    env["PYTHONPATH"] = str(REPO_ROOT) + os.pathsep + env.get("PYTHONPATH", "")
    env["PYTHONIOENCODING"] = "utf-8"
    return env


def start_server(store_dir: Path, port: int, log_path: Path) -> tuple[subprocess.Popen, Any]:
    log_handle = log_path.open("wb")
    command = [
        sys.executable,
        "-m",
        "chat_relay",
        "serve",
        "--store",
        str(store_dir),
        "--host",
        "127.0.0.1",
        "--port",
        str(port),
    ]
    process = subprocess.Popen(  # noqa: S603 - controlled test subprocess
        command,
        cwd=str(REPO_ROOT),
        env=server_env(),
        stdout=log_handle,
        stderr=subprocess.STDOUT,
    )
    return process, log_handle


def stop_server(process: subprocess.Popen, log_handle: Any) -> None:
    if process.poll() is None:
        process.terminate()
        try:
            process.wait(timeout=15)
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait(timeout=10)
    with contextlib.suppress(OSError):
        log_handle.close()


class TempStoreMixin:
    def setUp(self) -> None:  # type: ignore[override]
        self._temp_dir = tempfile.TemporaryDirectory(prefix="chat-relay-test-")
        self.store = Path(self._temp_dir.name)
        self.relay = ChatRelay(self.store)

    def tearDown(self) -> None:  # type: ignore[override]
        with contextlib.suppress(Exception):
            self.relay.close()
        self._temp_dir.cleanup()


def write_journal_records(path: Path, records: list[dict[str, Any]]) -> None:
    lines = []
    for record in records:
        if isinstance(record, str):
            lines.append(record)
        else:
            lines.append(json.dumps(record, ensure_ascii=False, separators=(",", ":")))
    path.write_text("\n".join(lines) + "\n", encoding="utf-8")


def envelope(seq: int, ticket: str, content: str, message_id: str | None = None) -> dict[str, Any]:
    return Message(
        seq=seq,
        id=message_id or f"t{seq}",
        ticket_id=ticket,
        content=content,
        sender="customer",
    ).to_envelope()


# ---------------------------------------------------------------------------
# Legacy line-based storage
# ---------------------------------------------------------------------------


class LegacyLineParsingTests(unittest.TestCase):
    def setUp(self) -> None:
        self._temp = tempfile.TemporaryDirectory(prefix="cr-legacy-")
        self.dir = Path(self._temp.name)

    def tearDown(self) -> None:
        self._temp.cleanup()

    def test_all_historical_separators(self) -> None:
        cases = {
            "tab": "7\t你好\t后缀",
            "pipe": "8|你好",
            "fullwidth_pipe": "9｜你好",
            "colon": "10:你好",
            "fullwidth_colon": "11：你好",
            "brackets": "[12] 你好",
            "chinese_brackets": "【13】你好",
            "kv_prefix": "seq=14 你好",
            "space": "15 你好",
            "dash": "16-你好",
        }
        for label, line in cases.items():
            with self.subTest(label=label):
                from chat_relay.legacy import parse_legacy_line

                record = parse_legacy_line(line, line_no=1)
                self.assertIsNotNone(record, f"could not parse {label}: {line!r}")
                assert record is not None
                self.assertGreaterEqual(record.seq or 0, 7)
                self.assertIn("你好", record.content)

    def test_gbk_file_is_not_garbled(self) -> None:
        path = self.dir / "old_gbk.txt"
        rows = ["1\t您好，地下车库信号不好", "2|六条消息请补齐", "3：发票抬头开错了"]
        path.write_bytes(("\r\n".join(rows) + "\r\n").encode("gb18030"))
        result = read_legacy_file(path)
        self.assertIn(result.encoding, ("gb18030", "gbk", "utf-8"))
        self.assertEqual(len(result.records), 3)
        self.assertEqual(result.records[0].content, "您好，地下车库信号不好")
        self.assertEqual(result.records[1].content, "六条消息请补齐")
        self.assertEqual(result.records[2].content, "发票抬头开错了")
        self.assertEqual([r.seq for r in result.records], [1, 2, 3])
        self.assertEqual(result.skipped, [])

    def test_utf8_bom_and_utf16(self) -> None:
        utf8_bom = self.dir / "bom.txt"
        utf8_bom.write_bytes("\ufeff1\t带BOM的中文".encode("utf-8"))
        result = read_legacy_file(utf8_bom)
        self.assertEqual(result.encoding, "utf-8-sig")
        self.assertEqual(result.records[0].content, "带BOM的中文")

        utf16 = self.dir / "u16.txt"
        utf16.write_text("1\tUTF16中文行\n", encoding="utf-16")
        result16 = read_legacy_file(utf16)
        self.assertEqual(result16.encoding, "utf-16")
        self.assertEqual(result16.records[0].content, "UTF16中文行")

    def test_json_lines_and_missing_type_defaults(self) -> None:
        path = self.dir / "rows.jsonl"
        path.write_text(
            "\n".join(
                [
                    json.dumps({"seq": 1, "content": "只有序号和内容"}, ensure_ascii=False),
                    json.dumps({"seq": 2, "content": "空类型", "type": ""}, ensure_ascii=False),
                    json.dumps(
                        {"seq": 3, "text": "别名字段", "kind": "image", "from": "agent"},
                        ensure_ascii=False,
                    ),
                ]
            )
            + "\n",
            encoding="utf-8",
        )
        result = read_legacy_file(path)
        self.assertEqual([r.seq for r in result.records], [1, 2, 3])
        self.assertIsNone(result.records[0].msg_type)
        self.assertEqual(result.records[2].msg_type, "image")
        self.assertEqual(result.records[2].sender, "agent")
        self.assertEqual(result.records[2].content, "别名字段")

    def test_unrecognised_lines_are_reported_not_fatal(self) -> None:
        path = self.dir / "mixed.txt"
        path.write_text(
            "1\t正常行\n这是半截坏记录{{{\n2\t第二条正常行\n   \n",
            encoding="utf-8",
        )
        result = read_legacy_file(path)
        self.assertEqual(len(result.records), 2)
        self.assertEqual(len(result.skipped), 1)
        self.assertEqual(result.skipped[0]["line_no"], 2)


# ---------------------------------------------------------------------------
# Journal corruption isolation
# ---------------------------------------------------------------------------


class JournalCorruptionTests(TempStoreMixin, unittest.TestCase):
    def journal_path(self, ticket: str = "WO-BAD") -> Path:
        return self.relay._journal_path(ticket)

    def test_corrupt_middle_line_does_not_block_later_records(self) -> None:
        path = self.journal_path()
        write_journal_records(
            path,
            [
                envelope(1, "WO-BAD", "坏行之前"),
                "这是写到一半跳闸的半截记录{{{broken",
                envelope(2, "WO-BAD", "坏行之后第一条"),
                envelope(3, "WO-BAD", "坏行之后第二条"),
            ],
        )
        snapshot = read_snapshot(path)
        self.assertEqual([m.seq for m in snapshot.messages], [1, 2, 3])
        self.assertEqual(len(snapshot.corrupt), 1)
        self.assertEqual(snapshot.corrupt[0].line_no, 2)
        self.assertIn("JSON", snapshot.corrupt[0].reason)
        self.assertEqual(snapshot.head_seq, 3)

        # Opening the relay and appending still works and keeps order.
        state = self.relay.state("WO-BAD")
        self.assertEqual(state["message_count"], 3)
        self.assertEqual(state["corrupt_count"], 1)
        result = self.relay.publish("WO-BAD", "堵住后面的情况没有再发生")
        self.assertEqual(result.message.seq, 4)
        self.assertEqual([m.seq for m in self.relay.all_messages("WO-BAD")], [1, 2, 3, 4])

    def test_checksum_mismatch_is_isolated(self) -> None:
        path = self.journal_path("WO-CRC")
        good = envelope(1, "WO-CRC", "原始内容")
        tampered = dict(good)
        tampered["content"] = "被篡改的内容"
        write_journal_records(
            path,
            [good, tampered, envelope(2, "WO-CRC", "后续正常")],
        )
        snapshot = read_snapshot(path)
        self.assertEqual([m.seq for m in snapshot.messages], [1, 2])
        self.assertEqual(len(snapshot.corrupt), 1)
        self.assertIn("checksum", snapshot.corrupt[0].reason)

    def test_torn_tail_is_truncated_and_sequence_continues(self) -> None:
        path = self.journal_path("WO-TAIL")
        good_line = json.dumps(
            envelope(1, "WO-TAIL", "完整落盘的一条"), ensure_ascii=False, separators=(",", ":")
        )
        torn_tail = '{"seq": 2, "id": "t2", "content": "写到一半跳闸'
        path.write_text(good_line + "\n" + torn_tail, encoding="utf-8")

        relay = ChatRelay(self.store)
        try:
            state = relay.state("WO-TAIL")
            self.assertEqual(state["message_count"], 1)
            self.assertIsNotNone(state["repaired_tail"])
            result = relay.publish("WO-TAIL", "重启后接着写")
            self.assertEqual(result.message.seq, 2)
            messages = relay.all_messages("WO-TAIL")
            self.assertEqual(
                [(m.seq, m.content) for m in messages],
                [(1, "完整落盘的一条"), (2, "重启后接着写")],
            )
        finally:
            relay.close()

    def test_blank_lines_are_ignored(self) -> None:
        path = self.journal_path("WO-BLANK")
        write_journal_records(
            path,
            [envelope(1, "WO-BLANK", "a"), "", "   ", envelope(2, "WO-BLANK", "b")],
        )
        snapshot = read_snapshot(path)
        self.assertEqual([m.seq for m in snapshot.messages], [1, 2])
        self.assertEqual(snapshot.corrupt, [])


# ---------------------------------------------------------------------------
# The six guarantees, core level
# ---------------------------------------------------------------------------


class ReconnectBackfillTests(TempStoreMixin, unittest.TestCase):
    TICKET = "WO-GARAGE"
    SIX = [f"断网两秒期间对面发来的第{k}条" for k in range(1, 7)]

    def _publish_history(self, through: int) -> None:
        for seq in range(1, through + 1):
            self.relay.publish(self.TICKET, f"早期消息{seq}", message_id=f"early-{seq}")

    def test_six_missed_messages_backfilled_after_new_link(self) -> None:
        # The first link: window connected, consumed and acked seq 1..3.
        first = self.relay.connect(self.TICKET, "agent-desk", link_id="link-old-001")
        self._publish_history(3)
        first.poll()
        self.assertEqual(first.ack(3), 3)
        first.close()

        # Signal drops for a couple of seconds; the peer sends six messages
        # that the old link never delivers.
        for index, content in enumerate(self.SIX, start=4):
            self.relay.publish(self.TICKET, content, message_id=f"outage-{index}")

        # The link is rebuilt and gets a brand-new id that cannot match the
        # old connection — but the stable ticket/subscriber identity does.
        rebuilt = self.relay.connect(self.TICKET, "agent-desk", link_id="link-new-002")
        self.assertNotEqual(rebuilt.link_id, "link-old-001")
        self.assertEqual(rebuilt.start_position, 3)
        self.assertEqual([m.seq for m in rebuilt.backlog], [4, 5, 6, 7, 8, 9])
        self.assertEqual([m.content for m in rebuilt.backlog], self.SIX)

        # A second rebuild without an explicit link id mints yet another one
        # and still resumes from the durable cursor (3 here until ack).
        again = self.relay.connect(self.TICKET, "agent-desk")
        self.assertTrue(again.link_id.startswith("link-"))
        self.assertNotEqual(again.link_id, "link-new-002")
        self.assertEqual([m.seq for m in again.backlog], [4, 5, 6, 7, 8, 9])

    def test_explicit_after_does_not_overwrite_durable_cursor(self) -> None:
        self._publish_history(5)
        self.relay.ack(self.TICKET, "agent-desk", 5)
        full = self.relay.connect(self.TICKET, "agent-desk", after_seq=0)
        self.assertEqual(len(full.backlog), 5)
        self.assertEqual(self.relay.cursor(self.TICKET, "agent-desk"), 5)


class DedupAndOrderTests(TempStoreMixin, unittest.TestCase):
    def test_duplicate_publish_with_same_id_collapses(self) -> None:
        first = self.relay.publish("WO-DUP", "同一条消息", message_id="msg-1")
        second = self.relay.publish("WO-DUP", "同一条消息（重发）", message_id="msg-1")
        self.assertFalse(first.duplicate)
        self.assertTrue(second.duplicate)
        self.assertEqual(second.message.seq, first.message.seq)
        self.assertEqual(len(self.relay.all_messages("WO-DUP")), 1)

    def test_overlapping_redelivery_renders_once_in_order(self) -> None:
        for seq in range(1, 10):
            self.relay.publish("WO-ORDER", f"消息{seq}", message_id=f"m{seq}")
        batch = self.relay.messages_after("WO-ORDER", after_seq=2)
        inbox = OrderedInbox(after_seq=2)
        released = inbox.add_many(batch)
        self.assertEqual([m.seq for m in released], list(range(3, 10)))
        # The server replays the same overlapping range after a shaky reconnect.
        again = inbox.add_many(dedupe_messages(batch))
        self.assertEqual(again, [])
        self.assertEqual([m.seq for m in inbox.delivered], list(range(3, 10)))

    def test_inbox_buffers_out_of_order_and_releases_fifo(self) -> None:
        inbox = OrderedInbox(after_seq=0)
        m1 = Message(seq=1, id="a1", ticket_id="T", content="1")
        m2 = Message(seq=2, id="a2", ticket_id="T", content="2")
        m3 = Message(seq=3, id="a3", ticket_id="T", content="3")
        self.assertEqual(inbox.add(m3), [])  # waits for the prefix
        self.assertEqual(inbox.add(m2), [])
        released = inbox.add(m1)
        self.assertEqual([m.seq for m in released], [1, 2, 3])
        # Duplicate of an already rendered message never reappears.
        self.assertEqual(inbox.add(m2), [])

    def test_concurrent_publishers_get_gapless_fifo_sequences(self) -> None:
        ticket = "WO-CONC"
        threads = 8
        per_thread = 25
        barrier = threading.Barrier(threads)
        errors: list[BaseException] = []

        def worker(worker_index: int) -> None:
            try:
                barrier.wait(timeout=10)
                for index in range(per_thread):
                    self.relay.publish(
                        ticket,
                        f"w{worker_index}-m{index}",
                        message_id=f"w{worker_index}-{index}",
                    )
            except BaseException as exc:  # pragma: no cover - reported below
                errors.append(exc)

        workers = [threading.Thread(target=worker, args=(i,)) for i in range(threads)]
        for worker_thread in workers:
            worker_thread.start()
        for worker_thread in workers:
            worker_thread.join(timeout=30)
        self.assertEqual(errors, [])
        messages = self.relay.all_messages(ticket)
        self.assertEqual(len(messages), threads * per_thread)
        self.assertEqual([m.seq for m in messages], list(range(1, threads * per_thread + 1)))
        self.assertEqual(len({m.id for m in messages}), threads * per_thread)

        subscription = self.relay.connect(ticket, "consumer")
        self.assertEqual(
            [m.seq for m in subscription.backlog],
            list(range(1, threads * per_thread + 1)),
        )


class TwoWindowsAndRestartTests(TempStoreMixin, unittest.TestCase):
    TICKET = "WO-TWO-WINDOWS"

    def test_two_windows_same_ticket_independent_cursors(self) -> None:
        for seq in range(1, 6):
            self.relay.publish(self.TICKET, f"历史{seq}", message_id=f"h{seq}")

        window_a = self.relay.connect(self.TICKET, "window-A", link_id="link-A-1")
        window_a.poll()
        window_a.ack(5)

        window_b = self.relay.connect(self.TICKET, "window-B", link_id="link-B-1")
        window_b.poll()
        # B freezes at the disconnect moment after acking only seq 2.
        window_b.ack(2)
        window_a.close()
        window_b.close()

        for seq in range(6, 9):
            self.relay.publish(self.TICKET, f"新消息{seq}", message_id=f"n{seq}")

        # A is live-ish and only wants 6..8.
        resumed_a = self.relay.connect(self.TICKET, "window-A", link_id="link-A-2")
        self.assertEqual([m.seq for m in resumed_a.backlog], [6, 7, 8])

        # B was stuck at 2; its rebuild backfills 3..8 (with overlap that
        # the render inbox deduplicates).
        resumed_b = self.relay.connect(self.TICKET, "window-B", link_id="link-B-2")
        self.assertEqual([m.seq for m in resumed_b.backlog], [3, 4, 5, 6, 7, 8])
        inbox = OrderedInbox(after_seq=2)
        rendered = inbox.add_many(resumed_b.backlog)
        self.assertEqual([m.seq for m in rendered], [3, 4, 5, 6, 7, 8])
        self.assertEqual(len(inbox.delivered), 6)

    def test_restart_resumes_at_saved_position(self) -> None:
        for seq in range(1, 6):
            self.relay.publish(self.TICKET, f"重启前{seq}", message_id=f"r{seq}")
        subscription = self.relay.connect(self.TICKET, "desk", link_id="link-before")
        subscription.poll()
        subscription.ack(3)
        subscription.close()
        self.relay.close()

        # Service restart: a brand-new relay over the same directory.
        restarted = ChatRelay(self.store)
        try:
            self.assertEqual(restarted.cursor(self.TICKET, "desk"), 3)
            resumed = restarted.connect(self.TICKET, "desk", link_id="link-after-restart")
            self.assertEqual([m.seq for m in resumed.backlog], [4, 5])
            resumed.ack(5)

            restarted.publish(self.TICKET, "重启后第一条", message_id="after-restart-1")
            self.assertEqual(restarted.state(self.TICKET)["head_seq"], 6)
        finally:
            restarted.close()

        # Second restart: the acked position and the new message survive.
        second = ChatRelay(self.store)
        try:
            self.assertEqual(second.cursor(self.TICKET, "desk"), 5)
            again = second.connect(self.TICKET, "desk")
            self.assertEqual([m.seq for m in again.backlog], [6])
            self.assertEqual(again.backlog[0].content, "重启后第一条")
            self.assertTrue((self.store / "cursors.json").exists())
            self.assertTrue((self.store / "tickets").exists())
        finally:
            second.close()

    def test_cursor_never_moves_backwards(self) -> None:
        self.relay.publish(self.TICKET, "x", message_id="x1")
        self.relay.ack(self.TICKET, "desk", 5)
        self.assertEqual(self.relay.ack(self.TICKET, "desk", 2), 5)
        self.assertEqual(self.relay.cursor(self.TICKET, "desk"), 5)

    def test_anonymous_subscription_keeps_position_in_memory_only(self) -> None:
        self.relay.publish(self.TICKET, "anon", message_id="anon1")
        sub = self.relay.connect(self.TICKET)
        self.assertEqual(len(sub.backlog), 1)
        self.assertIsNone(sub.ack(1))


# ---------------------------------------------------------------------------
# Legacy import through the relay
# ---------------------------------------------------------------------------


class LegacyImportTests(TempStoreMixin, unittest.TestCase):
    def _legacy_file(self, name: str, text: str, encoding: str = "utf-8") -> Path:
        path = self.store / name
        path.write_bytes(text.encode(encoding))
        return path

    def test_import_gbk_rows_with_defaults_and_preserved_order(self) -> None:
        path = self._legacy_file(
            "old.txt",
            "1\t你好客服\n2|第二条留言\n3：第三条留言\n",
            encoding="gb18030",
        )
        report = import_legacy_file(self.relay, path, "WO-LEG")
        self.assertEqual(report.encoding, "gb18030")
        self.assertEqual((report.imported, report.duplicates, report.skipped), (3, 0, 0))
        messages = self.relay.all_messages("WO-LEG")
        self.assertEqual([m.seq for m in messages], [1, 2, 3])
        self.assertEqual([m.legacy_seq for m in messages], [1, 2, 3])
        self.assertTrue(all(m.origin == "legacy" for m in messages))
        self.assertTrue(all(m.type == "text" for m in messages))
        self.assertTrue(all(m.sender == "unknown" for m in messages))
        self.assertEqual(messages[0].content, "你好客服")

    def test_empty_and_missing_type_fall_back_to_text(self) -> None:
        path = self._legacy_file(
            "rows.jsonl",
            "\n".join(
                [
                    json.dumps({"seq": 1, "content": "无类型字段"}, ensure_ascii=False),
                    json.dumps({"seq": 2, "content": "空类型", "type": "  "}, ensure_ascii=False),
                    json.dumps(
                        {"seq": 3, "content": "图片消息", "type": "image", "sender": "agent"},
                        ensure_ascii=False,
                    ),
                ]
            )
            + "\n",
        )
        report = import_legacy_file(self.relay, path, "WO-LEG-JSON")
        self.assertEqual(report.imported, 3)
        messages = self.relay.all_messages("WO-LEG-JSON")
        self.assertEqual([m.type for m in messages], ["text", "text", "image"])
        self.assertEqual([m.sender for m in messages], ["unknown", "unknown", "agent"])

    def test_reimport_is_one_shot_and_idempotent(self) -> None:
        path = self._legacy_file("old.txt", "1\t第一条\n2\t第二条\n", encoding="gb18030")
        first = import_legacy_file(self.relay, path, "WO-MIG")
        self.assertFalse(first.already_imported)
        self.assertEqual(first.imported, 2)
        second = import_legacy_file(self.relay, path, "WO-MIG")
        self.assertTrue(second.already_imported)
        self.assertEqual(len(self.relay.all_messages("WO-MIG")), 2)
        self.assertTrue((self.store / "legacy_migrations.json").exists())

        forced = import_legacy_file(self.relay, path, "WO-MIG", force=True)
        self.assertEqual(forced.imported, 0)
        self.assertEqual(forced.duplicates, 2)
        self.assertEqual(len(self.relay.all_messages("WO-MIG")), 2)

    def test_corrupt_legacy_lines_are_isolated(self) -> None:
        path = self._legacy_file("mixed.txt", "1\t好行一\n半截坏数据{{{\n2\t好行二\n")
        report = import_legacy_file(self.relay, path, "WO-MIX")
        self.assertEqual(report.imported, 2)
        self.assertEqual(report.skipped, 1)
        self.assertEqual([m.content for m in self.relay.all_messages("WO-MIX")], ["好行一", "好行二"])

    def test_demo_seed_layout(self) -> None:
        summary = seed_demo(self.store)
        self.assertEqual(summary["main_ticket_messages"], 9)
        self.assertEqual(summary["main_ticket_head_seq"], 9)
        self.assertEqual(summary["corrupt_lines_detected"], 1)
        relay = ChatRelay(self.store)
        try:
            main = relay.all_messages(DEMO_TICKET)
            self.assertEqual(len(main), 9)
            self.assertIn("legacy", {m.origin for m in main})
            self.assertEqual(
                [m.content for m in main if m.origin == "new"][-6:],
                OUTAGE_MESSAGES,
            )
            corrupt_state = relay.state("WO-CORRUPT-DEMO")
            self.assertEqual(corrupt_state["message_count"], 3)
            self.assertEqual(corrupt_state["corrupt_count"], 1)
        finally:
            relay.close()


# ---------------------------------------------------------------------------
# Full narrative scenario in one chain
# ---------------------------------------------------------------------------


class FullStoryNarrativeTests(TempStoreMixin, unittest.TestCase):
    def test_entire_story_end_to_end(self) -> None:
        # 1. The old system's line storage is still on disk (GBK, no types).
        legacy_path = self.store / "years_ago.txt"
        legacy_path.write_bytes(
            "1\t早年的第一条留言\n2\t早年的第二条留言\n".encode("gb18030")
        )
        import_report = import_legacy_file(self.relay, legacy_path, "WO-STORY")
        self.assertEqual(import_report.imported, 2)

        # 2. The ticket is opened in a客服 window; it consumes the history.
        window = self.relay.connect("WO-STORY", "agent-window")
        self.assertEqual(len(window.backlog), 2)
        window.ack(2)

        # 3. Garage outage: six messages arrive server-side while the link
        #    is dead; the rebuilt link gets a new id.
        six = [f"车库断网六条之{i}" for i in range(1, 7)]
        for i, content in enumerate(six, start=1):
            self.relay.publish("WO-STORY", content, message_id=f"story-{i}")
        rebuilt = self.relay.connect("WO-STORY", "agent-window", link_id="link-after-outage")
        self.assertEqual([m.content for m in rebuilt.backlog], six)
        inbox = OrderedInbox(after_seq=2)
        self.assertEqual([m.content for m in inbox.add_many(rebuilt.backlog)], six)
        rebuilt.ack(8)

        # 4. A second window on the same ticket was stuck at the disconnect
        #    moment (cursor 2); it catches the same ordered history.
        stuck = self.relay.connect("WO-STORY", "second-window")
        self.assertEqual([m.seq for m in stuck.backlog], list(range(1, 9)))
        second_inbox = OrderedInbox()
        rendered = second_inbox.add_many(dedupe_messages(stuck.backlog))
        self.assertEqual([m.seq for m in rendered], list(range(1, 9)))

        # 5. A half-written journal record exists but does not block the
        #    story ticket's own log (separate ticket) — and on the story
        #    ticket every seq 1..8 is intact and unique.
        self.assertEqual([m.seq for m in self.relay.all_messages("WO-STORY")], list(range(1, 9)))

        # 6. Restart the service; the window resumes at seq 8 and only gets
        #    genuinely new messages.
        self.relay.close()
        restarted = ChatRelay(self.store)
        try:
            self.assertEqual(restarted.cursor("WO-STORY", "agent-window"), 8)
            after_restart = restarted.connect("WO-STORY", "agent-window")
            self.assertEqual(after_restart.backlog, [])
            restarted.publish("WO-STORY", "重启后的新留言", message_id="story-9")
            resumed = restarted.connect("WO-STORY", "agent-window")
            self.assertEqual([m.content for m in resumed.backlog], ["重启后的新留言"])
        finally:
            restarted.close()


# ---------------------------------------------------------------------------
# HTTP API (in-process Tornado app)
# ---------------------------------------------------------------------------


class HttpApiTests(AsyncHTTPTestCase):
    def setUp(self) -> None:
        self._temp = tempfile.TemporaryDirectory(prefix="cr-http-")
        self.store = Path(self._temp.name)
        self.relay = ChatRelay(self.store)
        self.app = make_app(relay=self.relay)
        self.ws_conns: list[Any] = []
        super().setUp()

    def tearDown(self) -> None:
        for conn in self.ws_conns:
            with contextlib.suppress(Exception):
                conn.close()
        with contextlib.suppress(Exception):
            self.relay.close()
        super().tearDown()
        self._temp.cleanup()

    def get_app(self) -> Any:
        return self.app

    def _post(self, path: str, body: dict[str, Any]) -> Any:
        return self.fetch(
            path,
            method="POST",
            body=json.dumps(body, ensure_ascii=False).encode("utf-8"),
            headers={"Content-Type": "application/json"},
            raise_error=False,
        )

    def test_health_and_index(self) -> None:
        response = self.fetch("/healthz")
        self.assertEqual(response.code, 200)
        payload = json.loads(response.body)
        self.assertTrue(payload["ok"])
        self.assertEqual(payload["service"], "chat-relay")

    def test_publish_catchup_ack_connect_flow(self) -> None:
        response = self._post("/api/tickets/WO-HTTP/messages", {"content": "第一条"})
        self.assertEqual(response.code, 201, response.body)
        first = json.loads(response.body)["message"]
        self.assertEqual(first["seq"], 1)

        # Idempotent republish with the same key.
        response = self._post(
            "/api/tickets/WO-HTTP/messages",
            {"content": "第一条重发", "message_id": first["id"]},
        )
        self.assertEqual(response.code, 200)
        self.assertTrue(json.loads(response.body)["duplicate"])

        for index in range(2, 10):
            response = self._post(
                "/api/tickets/WO-HTTP/messages",
                {"content": f"消息{index}", "message_id": f"http-{index}"},
            )
            self.assertEqual(response.code, 201)

        response = self.fetch("/api/tickets/WO-HTTP/messages?after=3")
        self.assertEqual(response.code, 200)
        catchup = json.loads(response.body)
        self.assertEqual(catchup["head_seq"], 9)
        self.assertEqual([m["seq"] for m in catchup["messages"]], list(range(4, 10)))

        response = self._post("/api/tickets/WO-HTTP/ack", {"sub": "win-1", "seq": 3})
        self.assertEqual(response.code, 200)
        self.assertEqual(json.loads(response.body)["cursor"], 3)

        response = self.fetch("/api/tickets/WO-HTTP/cursor?sub=win-1")
        self.assertEqual(json.loads(response.body)["cursor"], 3)

        response = self._post(
            "/api/connect",
            {"ticket": "WO-HTTP", "sub": "win-1", "link_id": "http-link-new"},
        )
        self.assertEqual(response.code, 201, response.body)
        connected = json.loads(response.body)
        self.assertEqual(connected["link_id"], "http-link-new")
        self.assertEqual(connected["cursor"], 3)
        self.assertEqual(connected["backlog_count"], 6)
        self.assertEqual([m["seq"] for m in connected["messages"]], list(range(4, 10)))

        response = self.fetch("/api/tickets/WO-HTTP/state")
        state = json.loads(response.body)
        self.assertEqual(state["head_seq"], 9)
        self.assertEqual(state["cursors"]["win-1"]["seq"], 3)

    def test_publish_requires_content(self) -> None:
        response = self._post("/api/tickets/WO-BAD/messages", {})
        self.assertEqual(response.code, 400)

    def test_legacy_import_endpoint(self) -> None:
        legacy = self.store / "legacy_http.txt"
        legacy.write_bytes("1\tHTTP导入的旧消息\n2|第二条\n".encode("gb18030"))
        response = self._post(
            "/api/legacy/import",
            {"path": str(legacy), "ticket": "WO-LEG-HTTP"},
        )
        self.assertEqual(response.code, 201, response.body)
        report = json.loads(response.body)
        self.assertEqual(report["imported"], 2)
        response = self.fetch("/api/tickets/WO-LEG-HTTP/messages")
        messages = json.loads(response.body)["messages"]
        self.assertEqual([m["content"] for m in messages], ["HTTP导入的旧消息", "第二条"])
        self.assertTrue(all(m["type"] == "text" for m in messages))

    def test_legacy_import_missing_file_is_404(self) -> None:
        response = self._post(
            "/api/legacy/import",
            {"path": str(self.store / "does-not-exist.txt"), "ticket": "X"},
        )
        self.assertEqual(response.code, 404)


class WebSocketResumeTests(AsyncHTTPTestCase):
    def setUp(self) -> None:
        self._temp = tempfile.TemporaryDirectory(prefix="cr-ws-")
        self.store = Path(self._temp.name)
        self.relay = ChatRelay(self.store)
        self.app = make_app(relay=self.relay)
        self.ws_conns: list[Any] = []
        super().setUp()

    def tearDown(self) -> None:
        for conn in self.ws_conns:
            with contextlib.suppress(Exception):
                conn.close()
        with contextlib.suppress(Exception):
            self.relay.close()
        super().tearDown()
        self._temp.cleanup()

    def get_app(self) -> Any:
        return self.app

    def _ws_url(self, query: str) -> str:
        return f"ws://127.0.0.1:{self.get_http_port()}/ws?{query}"

    @gen_test(timeout=15)
    def test_reconnect_with_new_link_backfills_six_in_order(self) -> Any:
        ws = yield websocket_connect(self._ws_url("ticket=WO-WS&sub=win-ws"))
        self.ws_conns.append(ws)
        hello = json.loads((yield ws.read_message()))
        self.assertEqual(hello["type"], "hello")
        self.assertTrue(hello["link_id"].startswith("link-"))
        self.assertEqual(hello["cursor"], 0)
        first_link = hello["link_id"]

        for seq in range(1, 4):
            self.relay.publish("WO-WS", f"连接期消息{seq}", message_id=f"ws-{seq}")
        for _ in range(3):
            frame = json.loads((yield ws.read_message()))
            self.assertEqual(frame["type"], "message")
        ws.write_message(json.dumps({"type": "ack", "seq": 3}))
        acked = json.loads((yield ws.read_message()))
        self.assertEqual(acked["type"], "acked")
        self.assertEqual(acked["cursor"], 3)

        ws.close()
        yield tornado.gen.sleep(0.1)

        # The outage: six messages while no window is connected.
        six = [f"WS断网六条之{i}" for i in range(1, 7)]
        for index, content in enumerate(six, start=4):
            self.relay.publish("WO-WS", content, message_id=f"ws-out-{index}")

        # Rebuild: a brand-new WebSocket (new link id), same ticket + sub.
        ws2 = yield websocket_connect(self._ws_url("ticket=WO-WS&sub=win-ws"))
        self.ws_conns.append(ws2)
        hello2 = json.loads((yield ws2.read_message()))
        self.assertEqual(hello2["type"], "hello")
        self.assertEqual(hello2["cursor"], 3)
        self.assertEqual(hello2["backlog_count"], 6)
        self.assertNotEqual(hello2["link_id"], first_link)

        received = []
        for _ in range(6):
            frame = json.loads((yield ws2.read_message()))
            self.assertEqual(frame["type"], "message")
            received.append(frame["message"])
        self.assertEqual([m["seq"] for m in received], [4, 5, 6, 7, 8, 9])
        self.assertEqual([m["content"] for m in received], six)

        # Ping/pong and server-side send paths are alive.
        ws2.write_message(json.dumps({"type": "ping"}))
        pong = json.loads((yield ws2.read_message()))
        self.assertEqual(pong["type"], "pong")
        ws2.write_message(
            json.dumps(
                {"type": "send", "content": "窗内直接发一条", "message_id": "ws-send-1"}
            )
        )
        published = json.loads((yield ws2.read_message()))
        self.assertEqual(published["type"], "published")
        self.assertFalse(published["duplicate"])
        framed = json.loads((yield ws2.read_message()))
        self.assertEqual(framed["type"], "message")
        self.assertEqual(framed["message"]["content"], "窗内直接发一条")
        ws2.close()

    @gen_test(timeout=15)
    def test_ws_missing_ticket_closes(self) -> Any:
        ws = yield websocket_connect(self._ws_url("sub=lonely"))
        self.ws_conns.append(ws)
        message = yield ws.read_message()
        self.assertIsNone(message)  # server closed the handshake channel


# ---------------------------------------------------------------------------
# Real subprocess restart over HTTP
# ---------------------------------------------------------------------------


class SubprocessRestartTests(unittest.TestCase):
    def setUp(self) -> None:
        self._temp = tempfile.TemporaryDirectory(prefix="cr-e2e-")
        self.store = Path(self._temp.name)
        self.port = free_port()
        self.log_path = self.store / "server.log"
        self.process: subprocess.Popen | None = None
        self.log_handle: Any = None
        self.addCleanup(self._cleanup_process)

    def tearDown(self) -> None:
        self._temp.cleanup()

    def _cleanup_process(self) -> None:
        if self.process is not None:
            stop_server(self.process, self.log_handle)
            self.process = None

    def _start(self) -> None:
        self.process, self.log_handle = start_server(self.store, self.port, self.log_path)
        wait_for_health(self.port)

    def test_server_restart_resumes_cursor_and_backfills(self) -> None:
        self._start()
        base = f"http://127.0.0.1:{self.port}"
        for seq in range(1, 4):
            status, payload = http_request(
                "POST",
                f"{base}/api/tickets/WO-E2E/messages",
                {"content": f"重启前{seq}", "message_id": f"e2e-{seq}"},
            )
            self.assertEqual(status, 201, payload)
        status, payload = http_request(
            "POST", f"{base}/api/tickets/WO-E2E/ack", {"sub": "desk", "seq": 3}
        )
        self.assertEqual(status, 200, payload)
        self.assertEqual(payload["cursor"], 3)

        # Messages 4..6 land while the service is about to be restarted.
        for seq in range(4, 7):
            status, payload = http_request(
                "POST",
                f"{base}/api/tickets/WO-E2E/messages",
                {"content": f"断线期{seq}", "message_id": f"e2e-{seq}"},
            )
            self.assertEqual(status, 201, payload)

        # Kill the service (simulating a restart) and bring it back on the
        # same store directory.
        stop_server(self.process, self.log_handle)
        self.process = None
        self.log_handle = None
        self.port = free_port()
        self._start()
        base = f"http://127.0.0.1:{self.port}"

        status, payload = http_request("GET", f"{base}/api/tickets/WO-E2E/cursor?sub=desk")
        self.assertEqual(status, 200, payload)
        self.assertEqual(payload["cursor"], 3)

        status, payload = http_request(
            "POST", f"{base}/api/connect", {"ticket": "WO-E2E", "sub": "desk"}
        )
        self.assertEqual(status, 201, payload)
        self.assertEqual(payload["cursor"], 3)
        self.assertEqual([m["seq"] for m in payload["messages"]], [4, 5, 6])
        self.assertEqual(
            [m["content"] for m in payload["messages"]],
            ["断线期4", "断线期5", "断线期6"],
        )

        status, payload = http_request("GET", f"{base}/api/tickets/WO-E2E/messages?after=0")
        self.assertEqual(status, 200)
        self.assertEqual([m["seq"] for m in payload["messages"]], [1, 2, 3, 4, 5, 6])


# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------


class CliTests(unittest.TestCase):
    def setUp(self) -> None:
        self._temp = tempfile.TemporaryDirectory(prefix="cr-cli-")
        self.store = Path(self._temp.name)

    def tearDown(self) -> None:
        self._temp.cleanup()

    def _run_cli(self, *args: str) -> dict[str, Any]:
        output = io.StringIO()
        with contextlib.redirect_stdout(output):
            exit_code = cli_main(["--store", str(self.store), *args])
        self.assertEqual(exit_code, 0, output.getvalue())
        return json.loads(output.getvalue())

    def test_publish_list_cursor_ack_and_legacy_import(self) -> None:
        published = self._run_cli(
            "publish", "--ticket", "WO-CLI", "--content", "命令行第一条", "--id", "cli-1"
        )
        self.assertFalse(published["duplicate"])
        self.assertEqual(published["message"]["seq"], 1)

        duplicate = self._run_cli(
            "publish", "--ticket", "WO-CLI", "--content", "重复", "--id", "cli-1"
        )
        self.assertTrue(duplicate["duplicate"])

        listed = self._run_cli("list", "--ticket", "WO-CLI")
        self.assertEqual([m["seq"] for m in listed["messages"]], [1])

        acked = self._run_cli("ack", "--ticket", "WO-CLI", "--sub", "cli-window", "--seq", "1")
        self.assertEqual(acked["cursor"], 1)
        cursor = self._run_cli("cursor", "--ticket", "WO-CLI", "--sub", "cli-window")
        self.assertEqual(cursor["cursor"], 1)

        legacy = self.store / "old_cli.txt"
        legacy.write_bytes("1\t命令行导入的旧行\n".encode("gb18030"))
        imported = self._run_cli(
            "import-legacy", "--ticket", "WO-CLI-LEG", "--file", str(legacy)
        )
        self.assertEqual(imported["imported"], 1)

        tickets = self._run_cli("tickets")
        self.assertIn("WO-CLI", tickets["tickets"])
        self.assertIn("WO-CLI-LEG", tickets["tickets"])

        state = self._run_cli("state", "--ticket", "WO-CLI")
        self.assertEqual(state["head_seq"], 1)


if __name__ == "__main__":
    unittest.main(verbosity=2)
