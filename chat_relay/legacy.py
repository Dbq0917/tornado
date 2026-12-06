"""Reading the old line-based ``seq + content`` chat storage.

The earliest version of the system stored every chat row as one text line
containing the sequence number and the content (for example
``"1\\t你好"`` or ``"1|你好"``).  Later rows gained optional fields such as
a message type, but old files only carry the two columns.

This module makes the new chain accept those files:

* encoding is detected (UTF-8 with/without BOM, UTF-16 with BOM, and the
  GBK/GB18030 family that produces the classic "乱码" when read as UTF-8);
* several historical line shapes are understood (tab/pipe/colon separated,
  bracketed ``[12]`` rows, ``seq=1`` prefixes and JSON lines);
* absent optional fields become explicit defaults (missing type ->
  ``"text"``) instead of staying blank and breaking renderers;
* unparseable / half-written lines are reported and skipped in isolation;
* an import ledger plus derived stable ids make migration one-shot and
  idempotent — re-importing the same file never duplicates a message.
"""

from __future__ import annotations

import hashlib
import json
import re
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Callable

from chat_relay.models import ORIGIN_LEGACY, MessageType, normalize_sender, normalize_type
from chat_relay.util import atomic_write_json, utc_now_iso

MIGRATION_LEDGER = "legacy_migrations.json"

#: Encoding candidates tried after BOM detection, in preference order.
_TEXT_CANDIDATES = ("utf-8-sig", "utf-8", "gb18030", "big5")

_JSON_FIELD_ALIASES = {
    "seq": ("seq", "sequence", "no", "index", "id_seq"),
    "content": ("content", "text", "body", "message", "msg", "payload"),
    "type": ("type", "msg_type", "message_type", "kind", "category"),
    "sender": ("sender", "from", "author", "role", "speaker", "user"),
    "ts": ("ts", "time", "timestamp", "created_at", "sent_at", "date"),
}

_BRACKETED_RE = re.compile(
    r"^\s*[\[\(【｢]?\s*(?P<seq>\d{1,12})\s*[\]\)】｣]?\s*"
    r"(?:[\t|｜:：;；\-–—]\s*|\s{1,})?(?P<content>\S.*?)\s*$"
)
_KV_SEQ_RE = re.compile(
    r"^\s*seq(?:uence|_no|_id)?\s*[=:：]\s*(?P<seq>\d{1,12})\s*[,\t|｜]?\s*"
    r"(?:content|text|body|message|msg)?\s*[=:：]?\s*(?P<content>.+?)\s*$",
    re.IGNORECASE,
)
_SEPARATOR_RE = re.compile(r"^(?P<seq>\d{1,12})\s*(?P<sep>[\t|｜:：])\s*(?P<content>.+)$")
_LEADING_NUMBER_RE = re.compile(r"^(?P<seq>\d{1,12})(?:\s+|[\-–—]\s*)(?P<content>\S.*)$")


@dataclass(frozen=True)
class LegacyRecord:
    """One normalised row from a legacy line file."""

    seq: int | None
    content: str
    msg_type: str | None = None
    sender: str | None = None
    ts: Any = None
    line_no: int = 0
    raw: str = ""


@dataclass
class LegacyFileResult:
    """Parsed legacy file contents plus per-line diagnostics."""

    path: Path
    encoding: str
    text: str
    records: list[LegacyRecord] = field(default_factory=list)
    skipped: list[dict[str, Any]] = field(default_factory=list)


@dataclass
class ImportReport:
    """Outcome of importing one legacy file into a ticket journal."""

    path: str
    ticket_id: str
    encoding: str
    lines_total: int = 0
    imported: int = 0
    duplicates: int = 0
    skipped: int = 0
    already_imported: bool = False
    message_ids: list[str] = field(default_factory=list)
    skipped_lines: list[dict[str, Any]] = field(default_factory=list)

    def to_dict(self) -> dict[str, Any]:
        return {
            "path": self.path,
            "ticket_id": self.ticket_id,
            "encoding": self.encoding,
            "lines_total": self.lines_total,
            "imported": self.imported,
            "duplicates": self.duplicates,
            "skipped": self.skipped,
            "already_imported": self.already_imported,
            "message_ids": self.message_ids,
            "skipped_lines": self.skipped_lines,
        }


def decode_legacy_bytes(raw: bytes) -> tuple[str, str]:
    """Decode legacy bytes, tolerating the encodings old Windows systems used.

    Returns ``(text, encoding_name)``.  UTF-8 (with or without BOM) is
    preferred; a strict UTF-8 failure falls back to GB18030 (the GBK
    family), which is exactly the "读出来是乱的" case.
    """
    if raw.startswith(b"\xef\xbb\xbf"):
        return raw.decode("utf-8-sig"), "utf-8-sig"
    if raw.startswith(b"\xff\xfe") or raw.startswith(b"\xfe\xff"):
        try:
            return raw.decode("utf-16"), "utf-16"
        except UnicodeDecodeError:
            pass
    for encoding in _TEXT_CANDIDATES:
        try:
            return raw.decode(encoding), encoding
        except (UnicodeDecodeError, LookupError):
            continue
    return raw.decode("utf-8", errors="replace"), "utf-8-replace"


def _pick_field(data: dict[str, Any], aliases: tuple[str, ...]) -> Any:
    for key in aliases:
        if key in data and data[key] is not None:
            return data[key]
    return None


def _parse_json_line(line: str, line_no: int, raw: str) -> LegacyRecord | None:
    try:
        data = json.loads(line)
    except (json.JSONDecodeError, ValueError):
        return None
    if not isinstance(data, dict):
        return None
    seq_value = _pick_field(data, _JSON_FIELD_ALIASES["seq"])
    content_value = _pick_field(data, _JSON_FIELD_ALIASES["content"])
    if content_value is None:
        return None
    try:
        seq = int(seq_value) if seq_value is not None and str(seq_value).strip() != "" else None
    except (TypeError, ValueError):
        seq = None
    type_value = _pick_field(data, _JSON_FIELD_ALIASES["type"])
    sender_value = _pick_field(data, _JSON_FIELD_ALIASES["sender"])
    ts_value = _pick_field(data, _JSON_FIELD_ALIASES["ts"])
    return LegacyRecord(
        seq=seq,
        content=str(content_value),
        msg_type=None if type_value is None else str(type_value),
        sender=None if sender_value is None else str(sender_value),
        ts=ts_value,
        line_no=line_no,
        raw=raw,
    )


def parse_legacy_line(line: str, line_no: int = 0) -> LegacyRecord | None:
    """Parse one legacy row.  Returns ``None`` when the line is not a row."""
    raw = line
    text = line.strip()
    if not text:
        return None
    if text.startswith("{"):
        record = _parse_json_line(text, line_no, raw)
        if record is not None:
            return record
    match = _SEPARATOR_RE.match(text)
    if match:
        return LegacyRecord(
            seq=int(match.group("seq")),
            content=match.group("content").strip(),
            line_no=line_no,
            raw=raw,
        )
    match = _KV_SEQ_RE.match(text)
    if match:
        return LegacyRecord(
            seq=int(match.group("seq")),
            content=match.group("content").strip(),
            line_no=line_no,
            raw=raw,
        )
    match = _BRACKETED_RE.match(text)
    if match and match.group("content"):
        return LegacyRecord(
            seq=int(match.group("seq")),
            content=match.group("content").strip(),
            line_no=line_no,
            raw=raw,
        )
    match = _LEADING_NUMBER_RE.match(text)
    if match:
        return LegacyRecord(
            seq=int(match.group("seq")),
            content=match.group("content").strip(),
            line_no=line_no,
            raw=raw,
        )
    return None


def read_legacy_file(path: Path | str) -> LegacyFileResult:
    """Decode and parse a whole legacy line file with per-line isolation."""
    target = Path(path)
    raw_bytes = target.read_bytes()
    text, encoding = decode_legacy_bytes(raw_bytes)
    result = LegacyFileResult(path=target, encoding=encoding, text=text)
    for line_no, line in enumerate(text.splitlines(), start=1):
        if not line.strip():
            continue
        record = parse_legacy_line(line, line_no)
        if record is None:
            result.skipped.append(
                {
                    "line_no": line_no,
                    "reason": "unrecognised legacy row",
                    "preview": line.strip()[:120],
                }
            )
        else:
            result.records.append(record)
    return result


def file_signature(path: Path, raw: bytes | None = None) -> dict[str, Any]:
    stat = path.stat()
    if raw is None:
        raw = path.read_bytes()
    return {
        "size": stat.st_size,
        "mtime_ns": stat.st_mtime_ns,
        "sha1": hashlib.sha1(raw).hexdigest(),
    }


def load_ledger(store_dir: Path | str) -> dict[str, Any]:
    path = Path(store_dir) / MIGRATION_LEDGER
    if not path.exists():
        return {"version": 1, "imports": {}}
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
    except (json.JSONDecodeError, OSError, UnicodeDecodeError):
        return {"version": 1, "imports": {}}
    if not isinstance(data, dict) or not isinstance(data.get("imports"), dict):
        return {"version": 1, "imports": {}}
    return data


def import_legacy_file(
    relay: Any,
    path: Path | str,
    ticket_id: str,
    *,
    default_type: str = MessageType.TEXT,
    default_sender: str = "unknown",
    force: bool = False,
    publisher: Callable[..., Any] | None = None,
) -> ImportReport:
    """Import a legacy line file into ``relay``'s ticket journal.

    ``relay`` only needs a ``publish(...)`` method (duck typing), which
    keeps the legacy layer independent of the concrete relay class.
    """
    target = Path(path)
    raw = target.read_bytes()
    parsed = read_legacy_file(target)
    signature = file_signature(target, raw)
    store_dir = getattr(relay, "root", None)
    ledger = load_ledger(store_dir) if store_dir is not None else {"version": 1, "imports": {}}
    ledger_key = str(target.resolve())
    previous = ledger["imports"].get(ledger_key)
    report = ImportReport(
        path=ledger_key,
        ticket_id=ticket_id,
        encoding=parsed.encoding,
        lines_total=len(parsed.records) + len(parsed.skipped),
        skipped=len(parsed.skipped),
        skipped_lines=parsed.skipped,
    )
    if (
        not force
        and isinstance(previous, dict)
        and previous.get("signature") == signature
        and previous.get("ticket_id") == ticket_id
    ):
        report.already_imported = True
        report.imported = int(previous.get("imported") or 0)
        report.message_ids = list(previous.get("message_ids") or [])
        return report

    publish = publisher or getattr(relay, "publish")
    for record in parsed.records:
        stable_seq = record.seq if record.seq is not None else record.line_no
        message_id = f"legacy:{ticket_id}:{stable_seq}"
        message_type = normalize_type(record.msg_type if record.msg_type else default_type)
        sender = normalize_sender(record.sender or default_sender)
        result = publish(
            ticket_id,
            record.content,
            message_id=message_id,
            sender=sender,
            type=message_type,
            ts=_coerce_ts(record.ts),
            origin=ORIGIN_LEGACY,
            legacy_seq=record.seq,
        )
        report.message_ids.append(message_id)
        if getattr(result, "duplicate", False):
            report.duplicates += 1
        else:
            report.imported += 1

    if store_dir is not None:
        ledger["imports"][ledger_key] = {
            "ticket_id": ticket_id,
            "signature": signature,
            "encoding": parsed.encoding,
            "imported": report.imported,
            "duplicates": report.duplicates,
            "skipped": report.skipped,
            "message_ids": report.message_ids,
            "imported_at": utc_now_iso(),
        }
        atomic_write_json(Path(store_dir) / MIGRATION_LEDGER, ledger)
    return report


def _coerce_ts(value: Any) -> float:
    """Best-effort conversion of a legacy timestamp to epoch seconds."""
    if value is None or value == "":
        return 0.0
    if isinstance(value, (int, float)) and not isinstance(value, bool):
        number = float(value)
        if number > 1e11:  # milliseconds
            number /= 1000.0
        return number
    text = str(value).strip()
    if not text:
        return 0.0
    if re.fullmatch(r"\d+(?:\.\d+)?", text):
        number = float(text)
        if number > 1e11:
            number /= 1000.0
        return number
    return 0.0
