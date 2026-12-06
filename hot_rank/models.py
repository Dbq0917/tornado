"""Data structures shared by the store, legacy importer and web layer."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

from hot_rank.errors import InvalidBatchError


@dataclass
class RankEntry:
    """One row of the ranking board."""

    link: str
    count: int
    seq: int
    rank: int = 0
    sources: dict[str, int] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        return {
            "rank": self.rank,
            "link": self.link,
            "count": self.count,
            "seq": self.seq,
            "sources": dict(self.sources),
        }


@dataclass
class LegacyRecord:
    """One successfully parsed legacy ``link number`` line."""

    link: str
    count: int
    lineno: int
    raw: str

    def to_dict(self) -> dict[str, Any]:
        return {"link": self.link, "count": self.count, "lineno": self.lineno}


@dataclass
class LegacyLineError:
    """A legacy line that could not be split into link and count."""

    lineno: int
    raw: str
    reason: str

    def to_dict(self) -> dict[str, Any]:
        return {"lineno": self.lineno, "raw": self.raw, "reason": self.reason}


@dataclass
class LegacyParseResult:
    """Result of parsing legacy line text."""

    records: list[LegacyRecord] = field(default_factory=list)
    errors: list[LegacyLineError] = field(default_factory=list)

    @property
    def counts(self) -> dict[str, int]:
        """Aggregated cumulative counts per link (duplicate lines sum)."""
        totals: dict[str, int] = {}
        for record in self.records:
            totals[record.link] = totals.get(record.link, 0) + record.count
        return totals


@dataclass
class LegacyImportResult:
    """Parse result for a legacy file plus the merge outcome."""

    path: str | None
    source_id: str
    records: list[LegacyRecord] = field(default_factory=list)
    errors: list[LegacyLineError] = field(default_factory=list)
    report: Any = None

    @property
    def counts(self) -> dict[str, int]:
        totals: dict[str, int] = {}
        for record in self.records:
            totals[record.link] = totals.get(record.link, 0) + record.count
        return totals

    def to_dict(self) -> dict[str, Any]:
        return {
            "path": self.path,
            "source_id": self.source_id,
            "record_count": len(self.records),
            "error_count": len(self.errors),
            "records": [record.to_dict() for record in self.records],
            "errors": [error.to_dict() for error in self.errors],
            "merge": self.report.to_dict() if self.report is not None else None,
        }


@dataclass
class BatchItem:
    """One changed link inside a daily batch (a positive delta)."""

    link: str
    delta: int
    event_id: str | None = None

    def to_dict(self) -> dict[str, Any]:
        payload: dict[str, Any] = {"link": self.link, "delta": self.delta}
        if self.event_id is not None:
            payload["event_id"] = self.event_id
        return payload

    @classmethod
    def from_dict(cls, obj: Any) -> "BatchItem":
        if not isinstance(obj, dict):
            raise InvalidBatchError(f"batch item must be an object, got {type(obj).__name__}")
        link = obj.get("link") or obj.get("url")
        if not isinstance(link, str) or not link.strip():
            raise InvalidBatchError("batch item requires a non-empty 'link'")
        delta = obj.get("delta", obj.get("count", obj.get("n", 1)))
        if isinstance(delta, bool) or not isinstance(delta, int):
            raise InvalidBatchError(f"batch item delta must be an integer, got {delta!r}")
        if delta < 0:
            raise InvalidBatchError("batch item delta must be non-negative")
        event_id = obj.get("event_id") or obj.get("id")
        return cls(link=link.strip(), delta=delta, event_id=str(event_id) if event_id else None)


@dataclass
class Batch:
    """A deduplicatable, arrival-ordered batch of per-link changes."""

    batch_id: str
    items: list[BatchItem]
    node: str = "default"
    day: str | None = None
    received_at: str | None = None
    order_hint: int | None = None

    def to_dict(self) -> dict[str, Any]:
        payload: dict[str, Any] = {
            "batch_id": self.batch_id,
            "node": self.node,
            "items": [item.to_dict() for item in self.items],
        }
        if self.day is not None:
            payload["day"] = self.day
        if self.received_at is not None:
            payload["received_at"] = self.received_at
        if self.order_hint is not None:
            payload["order_hint"] = self.order_hint
        return payload

    @classmethod
    def from_dict(cls, obj: Any) -> "Batch":
        if not isinstance(obj, dict):
            raise InvalidBatchError(f"batch must be an object, got {type(obj).__name__}")
        batch_id = obj.get("batch_id") or obj.get("id") or obj.get("batch")
        if not isinstance(batch_id, str) or not batch_id.strip():
            raise InvalidBatchError("batch requires a non-empty 'batch_id'")
        raw_items = obj.get("items") or obj.get("changes") or obj.get("entries")
        if not isinstance(raw_items, list) or not raw_items:
            raise InvalidBatchError("batch requires a non-empty 'items' list")
        items = [BatchItem.from_dict(item) for item in raw_items]
        node = obj.get("node") or obj.get("machine") or "default"
        if not isinstance(node, str) or not node.strip():
            node = "default"
        day = obj.get("day") or obj.get("date")
        order_hint = obj.get("order_hint") or obj.get("seq")
        if isinstance(order_hint, bool) or not isinstance(order_hint, int):
            order_hint = None
        return cls(
            batch_id=batch_id.strip(),
            items=items,
            node=node.strip(),
            day=str(day) if day is not None else None,
            received_at=str(obj["received_at"]) if obj.get("received_at") else None,
            order_hint=order_hint,
        )


@dataclass
class SubmitResult:
    """Outcome of staging a batch."""

    batch_id: str
    seq: int
    duplicate: bool
    path: str | None = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "batch_id": self.batch_id,
            "seq": self.seq,
            "duplicate": self.duplicate,
            "path": self.path,
        }


@dataclass
class SkippedSource:
    """A source file/batch that could not be merged and was isolated."""

    source: str
    reason: str
    kind: str = "source"

    def to_dict(self) -> dict[str, Any]:
        return {"source": self.source, "reason": self.reason, "kind": self.kind}


@dataclass
class MergeReport:
    """What one merge transaction applied."""

    cache_path: str = ""
    applied_batches: list[str] = field(default_factory=list)
    duplicate_batches: list[str] = field(default_factory=list)
    merged_sources: list[str] = field(default_factory=list)
    changed: dict[str, int] = field(default_factory=dict)
    entries: int = 0
    deduped_events: int = 0
    skipped: list[SkippedSource] = field(default_factory=list)

    def to_dict(self) -> dict[str, Any]:
        return {
            "cache_path": self.cache_path,
            "applied_batches": list(self.applied_batches),
            "duplicate_batches": list(self.duplicate_batches),
            "merged_sources": list(self.merged_sources),
            "changed": dict(self.changed),
            "entries": self.entries,
            "deduped_events": self.deduped_events,
            "skipped": [item.to_dict() for item in self.skipped],
        }
