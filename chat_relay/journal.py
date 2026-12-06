"""Durable per-ticket append-only JSON-line journal.

Reliability rules enforced here
------------------------------

* Every record is one JSON line carrying a monotonic ``seq`` and a CRC32
  checksum.  Appends are flushed and fsynced, so a committed record is
  durable.
* Reading is **line oriented**.  A line that is blank, not JSON, missing
  required fields, has a bad sequence or a mismatched checksum is reported
  as a :class:`CorruptLine` and skipped.  Because each record is its own
  line, one half-written or garbage record can never make the parser lose
  framing for the records after it: "半截坏的只扔它自己".
* A power trip mid-write leaves at most a truncated *tail* line (the writer
  always terminates a record with ``\\n``).  :func:`repair_torn_tail`
  truncates exactly that incomplete trailing segment; valid records and
  any corrupt-but-newline-terminated lines in the middle are untouched.
* Appends make sure the previous byte is a newline, so a repaired or
  hand-edited file never glues two records together.
"""

from __future__ import annotations

import json
import os
import re
from dataclasses import dataclass
from pathlib import Path
from typing import Any
from urllib.parse import quote, unquote

from chat_relay.models import Message, envelope_checksum
from chat_relay.util import append_bytes, fsync_directory

#: Ticket ids are encoded into file names so arbitrary work-order strings
#: (Chinese, slashes, ...) map to one safe, reversible path component.
def journal_filename(ticket_id: str) -> str:
    return quote(str(ticket_id), safe="") + ".log"


def ticket_from_filename(filename: str) -> str:
    stem = filename[:-4] if filename.endswith(".log") else filename
    return unquote(stem)


@dataclass(frozen=True)
class CorruptLine:
    """A single journal line that could not be interpreted."""

    line_no: int
    offset: int
    reason: str
    preview: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "line_no": self.line_no,
            "offset": self.offset,
            "reason": self.reason,
            "preview": self.preview[:120],
        }


@dataclass
class JournalSnapshot:
    """Result of scanning one journal file."""

    path: Path
    messages: list[Message]
    corrupt: list[CorruptLine]
    head_seq: int
    repaired_tail: CorruptLine | None = None

    def to_state(self) -> dict[str, Any]:
        return {
            "path": str(self.path),
            "head_seq": self.head_seq,
            "message_count": len(self.messages),
            "corrupt_count": len(self.corrupt),
            "corrupt_lines": [item.to_dict() for item in self.corrupt],
            "repaired_tail": self.repaired_tail.to_dict() if self.repaired_tail else None,
        }


def _preview(text: str) -> str:
    return text.strip()[:120]


def inspect_line(line: str) -> tuple[Message | None, str | None]:
    """Parse one journal line.

    Returns ``(message, None)`` for a valid record or
    ``(None, reason)`` for a corrupt one.  Blank lines are reported with
    reason ``"blank"`` so callers can ignore them quietly.
    """
    stripped = line.strip()
    if not stripped:
        return None, "blank"
    try:
        envelope = json.loads(stripped)
    except (json.JSONDecodeError, ValueError) as exc:
        return None, f"invalid JSON: {exc.msg}" if hasattr(exc, "msg") else "invalid JSON"
    if not isinstance(envelope, dict):
        return None, "record is not a JSON object"
    crc = envelope.get("crc")
    if crc is None:
        return None, "missing checksum"
    unsigned = {key: value for key, value in envelope.items() if key != "crc"}
    try:
        if int(crc) != envelope_checksum(unsigned):
            return None, "checksum mismatch (torn or tampered record)"
    except (TypeError, ValueError):
        return None, "bad checksum field"
    seq = envelope.get("seq")
    if isinstance(seq, bool) or not isinstance(seq, int) or seq < 1:
        return None, "missing or invalid seq"
    if not isinstance(envelope.get("id"), str) or not envelope["id"]:
        return None, "missing message id"
    content = envelope.get("content")
    if not isinstance(content, str):
        return None, "missing or invalid content"
    try:
        message = Message.from_envelope(envelope)
    except (KeyError, TypeError, ValueError) as exc:
        return None, f"invalid record fields: {exc}"
    return message, None


def scan_bytes(path: Path, data: bytes) -> JournalSnapshot:
    """Scan raw journal bytes, isolating every bad line."""
    messages: list[Message] = []
    corrupt: list[CorruptLine] = []
    offset = 0
    line_no = 0
    head_seq = 0
    # Split on LF; a trailing LF produces a final empty segment which is
    # the normal terminator, not a record.
    segments = data.split(b"\n")
    for index, segment in enumerate(segments):
        line_no += 1
        line_start = offset
        offset += len(segment) + (1 if index < len(segments) - 1 else 0)
        if index == len(segments) - 1 and segment == b"":
            break  # file ends with '\n'
        try:
            line_text = segment.decode("utf-8")
        except UnicodeDecodeError:
            corrupt.append(
                CorruptLine(line_no, line_start, "line is not valid UTF-8", "<binary>")
            )
            continue
        message, reason = inspect_line(line_text)
        if message is not None:
            messages.append(message)
            if message.seq > head_seq:
                head_seq = message.seq
        elif reason != "blank":
            corrupt.append(
                CorruptLine(
                    line_no, line_start, reason or "unparseable", _preview(line_text)
                )
            )
    return JournalSnapshot(path=path, messages=messages, corrupt=corrupt, head_seq=head_seq)


def read_snapshot(path: Path | str) -> JournalSnapshot:
    """Read and scan a journal file (missing file -> empty snapshot)."""
    target = Path(path)
    if not target.exists():
        return JournalSnapshot(path=target, messages=[], corrupt=[], head_seq=0)
    data = target.read_bytes()
    return scan_bytes(target, data)


def repair_torn_tail(path: Path | str) -> CorruptLine | None:
    """Remove a truncated/garbage *final* line left by a crashed write.

    Only the incomplete tail segment is dropped (truncated at the end of
    the last newline-terminated valid prefix).  Corrupt lines earlier in
    the file are deliberately left in place — they are isolated at read
    time instead of being "repaired" by deleting later records.
    """
    target = Path(path)
    if not target.exists() or target.stat().st_size == 0:
        return None
    data = target.read_bytes()
    last_lf = data.rfind(b"\n")
    tail = data[last_lf + 1 :]
    if not tail.strip():
        return None
    try:
        tail_text = tail.decode("utf-8")
    except UnicodeDecodeError:
        tail_text = tail.decode("utf-8", errors="replace")
    _message, reason = inspect_line(tail_text)
    if reason is None or reason == "blank":
        return None  # A complete (or blank) trailing segment; nothing torn.
    valid_end = last_lf + 1
    line_no = data.count(b"\n") + (0 if data.endswith(b"\n") else 1)
    damaged = CorruptLine(
        line_no=line_no,
        offset=valid_end,
        reason=f"torn trailing record removed ({reason})",
        preview=_preview(tail_text),
    )
    fd = os.open(str(target), os.O_WRONLY)
    try:
        os.ftruncate(fd, valid_end)
        os.fsync(fd)
    finally:
        os.close(fd)
    fsync_directory(target.parent)
    return damaged


def append_record(path: Path | str, message: Message) -> None:
    """Durably append one message envelope as a single terminated line."""
    target = Path(path)
    envelope = message.to_envelope()
    line = json.dumps(envelope, ensure_ascii=False, separators=(",", ":")) + "\n"
    payload = line.encode("utf-8")
    if target.exists() and target.stat().st_size > 0:
        with open(target, "rb") as handle:
            handle.seek(-1, os.SEEK_END)
            last_byte = handle.read(1)
        if last_byte != b"\n":
            # A previous writer died without terminating its line.  Repair
            # the framing by starting our record on a fresh line rather
            # than gluing onto the half record.
            append_bytes(target, b"\n")
    append_bytes(target, payload)


class TicketJournal:
    """In-memory handle for one ticket's journal.

    The relay serialises all mutation through its process-wide transaction
    lock; this class keeps the scanned records cached so sequence
    allocation and idempotency checks are O(1)-ish.
    """

    def __init__(self, path: Path | str, *, repair: bool = True) -> None:
        self.path = Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self.repaired_tail: CorruptLine | None = None
        if repair:
            self.repaired_tail = repair_torn_tail(self.path)
        snapshot = read_snapshot(self.path)
        if self.repaired_tail is not None:
            snapshot.repaired_tail = self.repaired_tail
            # Re-scan after truncation so the cache matches the bytes.
            snapshot = read_snapshot(self.path)
            snapshot.repaired_tail = self.repaired_tail
        self._messages: list[Message] = list(snapshot.messages)
        self._corrupt: list[CorruptLine] = list(snapshot.corrupt)
        self._head_seq = snapshot.head_seq
        self._ids: dict[str, Message] = {m.id: m for m in self._messages}

    @property
    def messages(self) -> list[Message]:
        return list(self._messages)

    @property
    def corrupt(self) -> list[CorruptLine]:
        return list(self._corrupt)

    @property
    def head_seq(self) -> int:
        return self._head_seq

    def find_id(self, message_id: str) -> Message | None:
        return self._ids.get(message_id)

    def after(self, seq: int, limit: int | None = None) -> list[Message]:
        result = [message for message in self._messages if message.seq > seq]
        if limit is not None:
            result = result[:limit]
        return result

    def append(self, message: Message) -> None:
        append_record(self.path, message)
        self._messages.append(message)
        self._ids[message.id] = message
        if message.seq > self._head_seq:
            self._head_seq = message.seq

    def state(self) -> dict[str, Any]:
        return {
            "path": str(self.path),
            "head_seq": self._head_seq,
            "message_count": len(self._messages),
            "corrupt_count": len(self._corrupt),
            "corrupt_lines": [item.to_dict() for item in self._corrupt],
            "repaired_tail": self.repaired_tail.to_dict() if self.repaired_tail else None,
        }
