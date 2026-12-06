"""The canonical chat message model and its on-disk envelope."""

from __future__ import annotations

import zlib
from dataclasses import dataclass, field
from typing import Any

#: Envelope format marker embedded in every new-format journal line.
FORMAT_VERSION = 1

#: Where a message came from.  Legacy rows are imported from the old
#: line-based storage; everything else is produced by the new chain.
ORIGIN_NEW = "new"
ORIGIN_LEGACY = "legacy"


class MessageType:
    """Known message types.  ``text`` is the default for missing/empty."""

    TEXT = "text"
    IMAGE = "image"
    FILE = "file"
    SYSTEM = "system"
    DEFAULT = TEXT


def normalize_type(value: Any) -> str:
    """Coerce a possibly missing/empty type to the default ``text``."""
    if value is None:
        return MessageType.DEFAULT
    text = str(value).strip()
    return text or MessageType.DEFAULT


def normalize_sender(value: Any, default: str = "unknown") -> str:
    """Coerce a possibly missing/empty sender to a stable default."""
    if value is None:
        return default
    text = str(value).strip()
    return text or default


def canonical_json(payload: dict[str, Any]) -> bytes:
    """Deterministic JSON encoding used for checksums."""
    import json

    return json.dumps(
        payload, ensure_ascii=False, sort_keys=True, separators=(",", ":")
    ).encode("utf-8")


def envelope_checksum(payload: dict[str, Any]) -> int:
    """CRC32 of an envelope without its ``crc`` field."""
    return zlib.crc32(canonical_json(payload)) & 0xFFFFFFFF


@dataclass(frozen=True)
class Message:
    """One chat message in a ticket's ordered, gapless sequence.

    ``seq`` is the per-ticket monotonic position (1-based, no gaps).
    ``id`` is the stable deduplication identity (producers may supply an
    idempotency key; legacy imports derive one from the old sequence).
    """

    seq: int
    id: str
    ticket_id: str
    content: str
    sender: str = "unknown"
    type: str = MessageType.TEXT
    ts: float = 0.0
    origin: str = ORIGIN_NEW
    legacy_seq: int | None = None
    extra: dict[str, Any] = field(default_factory=dict)

    def to_envelope(self) -> dict[str, Any]:
        """Serialise to the JSON-line journal envelope (with checksum)."""
        envelope: dict[str, Any] = {
            "v": FORMAT_VERSION,
            "seq": self.seq,
            "id": self.id,
            "ticket": self.ticket_id,
            "content": self.content,
            "sender": self.sender,
            "type": self.type,
            "ts": self.ts,
            "origin": self.origin,
        }
        if self.legacy_seq is not None:
            envelope["legacy_seq"] = self.legacy_seq
        if self.extra:
            envelope["extra"] = self.extra
        envelope["crc"] = envelope_checksum(envelope)
        return envelope

    @classmethod
    def from_envelope(cls, envelope: dict[str, Any]) -> "Message":
        """Rebuild a :class:`Message` from a validated journal envelope."""
        legacy_seq = envelope.get("legacy_seq")
        return cls(
            seq=int(envelope["seq"]),
            id=str(envelope["id"]),
            ticket_id=str(envelope.get("ticket", "")),
            content=str(envelope.get("content", "")),
            sender=normalize_sender(envelope.get("sender")),
            type=normalize_type(envelope.get("type")),
            ts=float(envelope.get("ts") or 0.0),
            origin=str(envelope.get("origin") or ORIGIN_NEW),
            legacy_seq=int(legacy_seq) if legacy_seq is not None else None,
            extra=dict(envelope.get("extra") or {}),
        )

    def to_dict(self) -> dict[str, Any]:
        """JSON-friendly API representation (flat, stable shape)."""
        view: dict[str, Any] = {
            "seq": self.seq,
            "id": self.id,
            "ticket_id": self.ticket_id,
            "content": self.content,
            "sender": self.sender,
            "type": self.type,
            "ts": self.ts,
            "origin": self.origin,
            "legacy_seq": self.legacy_seq,
        }
        view.update(self.extra)
        return view
