"""Durable merged cache and the locked multi-source merge engine.

The directory passed to :class:`HotRankStore` is the shared cache home:

``cache.json``
    The single merged ranking cache.  Every merge lands a completely new
    document with one atomic ``os.replace`` ("一次落进缓存").
``cache.lock``
    Dedicated lock file for the merge read-modify-write transaction, used
    with ``fcntl.flock`` so several processes can merge the same links.
``nodes/<node>.json``
    Cumulative per-machine shards (甲机 ten hits, 乙机 three hits ...).
    Each shard is updated under its own lock and atomically replaced.
``intake.jsonl`` + ``batches/<id>.json``
    Daily change batches.  The intake sequence is the arrival order; batch
    ids make redelivery idempotent and pending batches are applied in that
    order regardless of any ``day``/``seq`` hint inside the payload.
``quarantine/``
    Copies of a main cache file that could not be decoded.

Every input source is merged incrementally: cumulative snapshots contribute
only the delta versus the last merged baseline, so repeated or concurrent
merges never double count.  A bad source is caught per file and recorded in
:class:`~hot_rank.models.MergeReport.skipped`; the rest of the board is
unaffected.
"""

from __future__ import annotations

import json
import os
import shutil
from pathlib import Path
from typing import Any, Iterable

from hot_rank.legacy import parse_legacy_text, read_legacy_file
from hot_rank.models import (
    Batch,
    MergeReport,
    RankEntry,
    SkippedSource,
    SubmitResult,
)
from hot_rank.util import (
    atomic_write_json,
    batch_file_name,
    file_lock,
    read_json_file,
    safe_filename_identifier,
    utc_now_iso,
)

CACHE_FORMAT = "hot-rank-cache"
CACHE_VERSION = 1
TOP_LIMIT_DEFAULT = 10

_LEGACY_SUFFIXES = {".txt", ".log", ".list", ".csv", ".tsv", ".rank"}


def _validate_link(link: Any) -> str:
    if not isinstance(link, str) or not link.strip():
        raise ValueError("link must be a non-empty string")
    return link.strip()


def _validate_amount(amount: Any) -> int:
    if isinstance(amount, bool) or not isinstance(amount, int):
        raise ValueError("amount must be a non-negative integer")
    if amount < 0:
        raise ValueError("amount must be non-negative")
    return amount


class HotRankStore:
    """Owns one cache directory and all merge/display operations."""

    def __init__(self, directory: str | os.PathLike[str], *, display_toggle: int = 0):
        self.dir = Path(directory)
        self.cache_path = self.dir / "cache.json"
        self.lock_path = self.dir / "cache.lock"
        self.intake_path = self.dir / "intake.jsonl"
        self.intake_lock_path = self.dir / "intake.lock"
        self.batches_dir = self.dir / "batches"
        self.nodes_dir = self.dir / "nodes"
        self.quarantine_dir = self.dir / "quarantine"
        for path in (
            self.dir,
            self.batches_dir,
            self.nodes_dir,
            self.quarantine_dir,
        ):
            path.mkdir(parents=True, exist_ok=True)
        # Display-only tie alternation; one store instance serves one board
        # process, so consecutive rankings() calls swap tied pairs.
        self._display_toggle = int(display_toggle)
        self._cache = self._read_cache_file()

    # ------------------------------------------------------------------ cache

    def _empty_cache(self) -> dict[str, Any]:
        now = utc_now_iso()
        return {
            "format": CACHE_FORMAT,
            "version": CACHE_VERSION,
            "created_at": now,
            "updated_at": now,
            "next_seq": 1,
            "entries": {},
            "sources": {},
            "applied_batches": [],
            "dead_batches": [],
            "seen_events": [],
        }

    def _quarantine_cache(self) -> None:
        self.quarantine_dir.mkdir(parents=True, exist_ok=True)
        destination = self.quarantine_dir / f"cache.{utc_now_iso().replace(':', '')}.bad"
        try:
            shutil.move(str(self.cache_path), str(destination))
        except OSError:
            try:
                self.cache_path.unlink()
            except OSError:
                pass

    def _read_cache_file(self) -> dict[str, Any]:
        """Load the cache, returning a fresh empty document if absent/bad.

        A corrupt main cache is moved to ``quarantine/`` (it only wastes the
        old copy); call :meth:`merge` afterwards to rebuild from durable
        node shards and pending batches.
        """
        if not self.cache_path.exists():
            return self._empty_cache()
        try:
            payload = read_json_file(self.cache_path)
        except (json.JSONDecodeError, OSError, ValueError):
            self._quarantine_cache()
            return self._empty_cache()
        if not isinstance(payload, dict) or not isinstance(payload.get("entries"), dict):
            self._quarantine_cache()
            return self._empty_cache()
        payload.setdefault("format", CACHE_FORMAT)
        payload.setdefault("version", CACHE_VERSION)
        payload.setdefault("next_seq", max(1, len(payload["entries"]) + 1))
        payload.setdefault("sources", {})
        payload.setdefault("applied_batches", [])
        payload.setdefault("dead_batches", [])
        payload.setdefault("seen_events", [])
        return payload

    def snapshot(self) -> dict[str, Any]:
        """Return a fresh copy of the current merged cache document."""
        return json.loads(json.dumps(self._read_cache_file(), ensure_ascii=False))

    def get(self, link: str) -> dict[str, Any] | None:
        """Return the merged entry for ``link`` or ``None``."""
        cache = self._read_cache_file()
        entry = cache.get("entries", {}).get(_validate_link(link))
        return dict(entry) if isinstance(entry, dict) else None

    def stats(self) -> dict[str, Any]:
        cache = self._read_cache_file()
        entries = cache.get("entries", {})
        return {
            "directory": str(self.dir),
            "cache_path": str(self.cache_path),
            "links": len(entries),
            "total_hits": sum(int(e.get("count", 0)) for e in entries.values()),
            "applied_batches": len(cache.get("applied_batches", [])),
            "display_toggle": self._display_toggle,
        }

    # ------------------------------------------------------------- node shards

    def _node_lock_path(self, node: str) -> Path:
        return self.nodes_dir / f"{safe_filename_identifier(node)}.lock"

    def _node_shard_path(self, node: str) -> Path:
        return self.nodes_dir / f"{safe_filename_identifier(node)}.json"

    def record(self, link: str, amount: int = 1, *, node: str = "default") -> int:
        """Add ``amount`` hits to one machine's cumulative node shard.

        This is the per-machine counting step (甲机记十回、乙机记三回).
        The shard survives process restart and is merged later.  Concurrent
        records for the same node are serialised by a per-node lock.
        """
        link = _validate_link(link)
        amount = _validate_amount(amount)
        node = str(node or "default")
        shard_path = self._node_shard_path(node)
        with file_lock(self._node_lock_path(node)):
            try:
                shard = read_json_file(shard_path)
                if not isinstance(shard, dict) or not isinstance(shard.get("counts"), dict):
                    raise ValueError("invalid node shard")
            except (FileNotFoundError, json.JSONDecodeError, OSError, ValueError):
                shard = {"node": node, "revision": 0, "counts": {}}
            counts = shard["counts"]
            counts[link] = int(counts.get(link, 0)) + amount
            shard["node"] = node
            shard["revision"] = int(shard.get("revision", 0)) + 1
            shard["updated_at"] = utc_now_iso()
            atomic_write_json(shard_path, shard)
            return int(counts[link])

    def load_node_shard(self, node: str) -> dict[str, Any]:
        """Read a node's cumulative shard (empty shape when absent/bad)."""
        path = self._node_shard_path(node)
        try:
            shard = read_json_file(path)
        except (FileNotFoundError, json.JSONDecodeError, OSError):
            return {"node": node, "revision": 0, "counts": {}}
        if not isinstance(shard, dict) or not isinstance(shard.get("counts"), dict):
            return {"node": node, "revision": 0, "counts": {}}
        return shard

    # ------------------------------------------------------------ batch intake

    def _read_intake(self) -> list[dict[str, Any]]:
        records: list[dict[str, Any]] = []
        if not self.intake_path.exists():
            return records
        with open(self.intake_path, "r", encoding="utf-8") as handle:
            for line in handle:
                line = line.strip()
                if not line:
                    continue
                try:
                    record = json.loads(line)
                except json.JSONDecodeError:
                    # A torn tail / foreign line only costs that arrival row.
                    continue
                if isinstance(record, dict) and "batch_id" in record:
                    records.append(record)
        return records

    def _find_intake(self, batch_id: str) -> dict[str, Any] | None:
        for record in self._read_intake():
            if record.get("batch_id") == batch_id:
                return record
        return None

    def submit_batch(self, batch: Batch | dict[str, Any]) -> SubmitResult:
        """Durably stage a daily change batch.

        Submitting the same ``batch_id`` again is a redelivery and returns
        ``duplicate=True`` without assigning a new arrival sequence or
        storing a second copy.
        """
        if isinstance(batch, Batch):
            parsed = batch
        else:
            parsed = Batch.from_dict(batch)
        with file_lock(self.intake_lock_path):
            existing = self._find_intake(parsed.batch_id)
            if existing is not None:
                return SubmitResult(
                    batch_id=parsed.batch_id,
                    seq=int(existing.get("seq", 0)),
                    duplicate=True,
                )
            records = self._read_intake()
            seq = max((int(r.get("seq", 0)) for r in records), default=0) + 1
            received_at = utc_now_iso()
            payload = parsed.to_dict()
            payload["received_at"] = received_at
            file_name = batch_file_name(parsed.batch_id)
            batch_path = self.batches_dir / file_name
            atomic_write_json(batch_path, payload)
            arrival = {
                "seq": seq,
                "batch_id": parsed.batch_id,
                "file": file_name,
                "node": parsed.node,
                "day": parsed.day,
                "received_at": received_at,
            }
            with open(self.intake_path, "a", encoding="utf-8") as handle:
                handle.write(json.dumps(arrival, ensure_ascii=False) + "\n")
                handle.flush()
                os.fsync(handle.fileno())
            return SubmitResult(
                batch_id=parsed.batch_id, seq=seq, duplicate=False, path=str(batch_path)
            )

    # ------------------------------------------------------------- merge core

    def _apply_delta(
        self,
        cache: dict[str, Any],
        report: MergeReport,
        link: str,
        delta: int,
        *,
        provenance: str | None = None,
    ) -> None:
        if delta == 0:
            return
        entries = cache["entries"]
        entry = entries.get(link)
        if not isinstance(entry, dict):
            entry = {"count": 0, "seq": int(cache["next_seq"]), "sources": {}}
            cache["next_seq"] = int(cache["next_seq"]) + 1
            entries[link] = entry
        entry["count"] = max(0, int(entry.get("count", 0)) + int(delta))
        sources = entry.setdefault("sources", {})
        if provenance:
            sources[provenance] = int(sources.get(provenance, 0)) + int(delta)
        report.changed[link] = report.changed.get(link, 0) + int(delta)

    def _apply_counts_source(
        self,
        cache: dict[str, Any],
        report: MergeReport,
        state_key: str,
        display_name: str,
        counts: dict[str, int],
        *,
        kind: str,
    ) -> None:
        """Merge a cumulative per-link snapshot using delta vs baseline."""
        sources_state = cache.setdefault("sources", {})
        previous = sources_state.get(state_key)
        baseline = previous.get("counts", {}) if isinstance(previous, dict) else {}
        for raw_link, raw_total in counts.items():
            link = _validate_link(raw_link)
            total = _validate_amount(raw_total)
            delta = total - int(baseline.get(link, 0))
            if delta != 0:
                self._apply_delta(
                    cache, report, link, delta, provenance=display_name
                )
        sources_state[state_key] = {
            "kind": kind,
            "name": display_name,
            "counts": {str(link): int(total) for link, total in counts.items()},
            "merged_at": utc_now_iso(),
        }

    def _pending_batch_arrivals(self) -> list[dict[str, Any]]:
        """Return batch arrivals in arrival order.

        Intake rows carry the authoritative arrival sequence.  A batch file
        whose intake append was lost (crash between the atomic batch write
        and the intake append) is recovered from ``batches/``; such orphans
        are ordered after the recorded arrivals in directory iteration order.
        """
        arrivals = self._read_intake()
        referenced = {
            str(record.get("file") or batch_file_name(str(record.get("batch_id"))))
            for record in arrivals
        }
        next_seq = max((int(record.get("seq", 0)) for record in arrivals), default=0)
        orphans: list[dict[str, Any]] = []
        if self.batches_dir.exists():
            for path in sorted(self.batches_dir.glob("*.json")):
                if path.name in referenced:
                    continue
                try:
                    payload = read_json_file(path)
                    batch_id = str(
                        payload.get("batch_id") or payload.get("id") or path.stem
                    )
                except (json.JSONDecodeError, OSError, ValueError):
                    batch_id = path.stem
                next_seq += 1
                orphans.append(
                    {
                        "seq": next_seq,
                        "batch_id": batch_id,
                        "file": path.name,
                        "node": "default",
                        "day": None,
                        "received_at": None,
                        "orphan": True,
                    }
                )
        return sorted(arrivals + orphans, key=lambda record: int(record.get("seq", 0)))

    def _apply_pending_batches(
        self, cache: dict[str, Any], report: MergeReport
    ) -> None:
        applied = set(cache.get("applied_batches", []))
        dead = set(cache.get("dead_batches", []))
        seen_events = set(cache.get("seen_events", []))
        pending = [
            record
            for record in self._pending_batch_arrivals()
            if record.get("batch_id") not in applied
            and record.get("batch_id") not in dead
        ]
        # Arrival order is the intake sequence; embedded day/order_hint are
        # deliberately ignored so out-of-order delivery still lands FIFO.
        pending.sort(key=lambda record: int(record.get("seq", 0)))
        for arrival in pending:
            batch_id = str(arrival["batch_id"])
            file_name = str(arrival.get("file") or batch_file_name(batch_id))
            batch_path = self.batches_dir / file_name
            try:
                payload = read_json_file(batch_path)
                batch = Batch.from_dict(payload)
            except (FileNotFoundError, json.JSONDecodeError, OSError, ValueError) as exc:
                report.skipped.append(
                    SkippedSource(str(batch_path), f"{type(exc).__name__}: {exc}", "batch")
                )
                cache.setdefault("dead_batches", []).append(batch_id)
                continue
            # Collapse repeated links inside one batch (batch-level dedup).
            # Items carrying an event id are deduplicated by that id as well,
            # so a redelivered hit counts once even when the retry arrives in
            # a brand-new batch.  First applied (arrival order) wins.
            aggregated: dict[str, int] = {}
            batch_events: set[str] = set()
            for item in batch.items:
                event_id = item.event_id
                if event_id is not None:
                    if event_id in seen_events or event_id in batch_events:
                        report.deduped_events += 1
                        continue
                    batch_events.add(event_id)
                aggregated[item.link] = aggregated.get(item.link, 0) + item.delta
            seen_events.update(batch_events)
            for link, delta in aggregated.items():
                if delta:
                    self._apply_delta(
                        cache,
                        report,
                        link,
                        delta,
                        provenance=f"batch:{batch.node}",
                    )
            cache["seen_events"] = sorted(seen_events)
            cache.setdefault("applied_batches", []).append(batch_id)
            report.applied_batches.append(batch_id)

    def merge(self) -> MergeReport:
        """Merge every node shard and pending batch into ``cache.json``.

        The whole read-modify-write transaction is guarded by the cache lock
        and the cache document is written exactly once at the end.
        """
        report = MergeReport(cache_path=str(self.cache_path))
        with file_lock(self.lock_path):
            cache = self._read_cache_file()

            for shard_path in sorted(self.nodes_dir.glob("*.json")):
                try:
                    shard = read_json_file(shard_path)
                    if not isinstance(shard, dict) or not isinstance(
                        shard.get("counts"), dict
                    ):
                        raise ValueError("shard missing 'counts' object")
                    node_name = str(shard.get("node") or shard_path.stem)
                    counts = {str(k): int(v) for k, v in shard["counts"].items()}
                    self._apply_counts_source(
                        cache,
                        report,
                        state_key=f"node:{node_name}",
                        display_name=node_name,
                        counts=counts,
                        kind="node",
                    )
                    report.merged_sources.append(f"node:{node_name}")
                except Exception as exc:  # one rotten shard only wastes itself
                    report.skipped.append(
                        SkippedSource(
                            str(shard_path), f"{type(exc).__name__}: {exc}", "node_shard"
                        )
                    )

            self._apply_pending_batches(cache, report)

            cache["updated_at"] = utc_now_iso()
            atomic_write_json(self.cache_path, cache)
            self._cache = cache

        report.entries = len(cache.get("entries", {}))
        return report

    def merge_counts(
        self, counts: dict[str, int], *, source: str = "manual"
    ) -> MergeReport:
        """Merge an arbitrary cumulative ``{link: count}`` snapshot.

        Useful when each machine pushes its totals directly; repeated calls
        with the same snapshot are no-ops.
        """
        report = MergeReport(cache_path=str(self.cache_path))
        with file_lock(self.lock_path):
            cache = self._read_cache_file()
            normalized = {_validate_link(k): _validate_amount(v) for k, v in counts.items()}
            self._apply_counts_source(
                cache,
                report,
                state_key=f"direct:{source}",
                display_name=source,
                counts=normalized,
                kind="snapshot",
            )
            report.merged_sources.append(f"source:{source}")
            cache["updated_at"] = utc_now_iso()
            atomic_write_json(self.cache_path, cache)
            self._cache = cache
        report.entries = len(cache.get("entries", {}))
        return report

    def add(self, link: str, amount: int = 1) -> int:
        """Apply a positive hit delta directly to the merged cache."""
        link = _validate_link(link)
        amount = _validate_amount(amount)
        with file_lock(self.lock_path):
            cache = self._read_cache_file()
            report = MergeReport(cache_path=str(self.cache_path))
            self._apply_delta(cache, report, link, amount, provenance="direct")
            cache["updated_at"] = utc_now_iso()
            atomic_write_json(self.cache_path, cache)
            self._cache = cache
            return int(cache["entries"][link]["count"])

    def import_legacy_text(
        self, text: str, *, source_id: str | None = None
    ) -> tuple[Any, MergeReport]:
        """Parse legacy line text and merge it as one cumulative source."""
        parsed = parse_legacy_text(text)
        sid = safe_filename_identifier(source_id or "legacy-text", fallback="legacy")
        report = MergeReport(cache_path=str(self.cache_path))
        with file_lock(self.lock_path):
            cache = self._read_cache_file()
            if parsed.counts:
                self._apply_counts_source(
                    cache,
                    report,
                    state_key=f"legacy:{sid}",
                    display_name=f"legacy:{sid}",
                    counts=parsed.counts,
                    kind="legacy",
                )
                report.merged_sources.append(f"legacy:{sid}")
            cache["updated_at"] = utc_now_iso()
            atomic_write_json(self.cache_path, cache)
            self._cache = cache
        report.entries = len(cache.get("entries", {}))
        return parsed, report

    def import_legacy_file(
        self, path: str | os.PathLike[str], *, source_id: str | None = None
    ) -> Any:
        """Read a legacy line file and merge its counts into the cache."""
        from hot_rank.models import LegacyImportResult

        path = Path(path)
        parsed = read_legacy_file(path)
        sid = source_id or path.stem
        result = LegacyImportResult(
            path=str(path),
            source_id=sid,
            records=parsed.records,
            errors=parsed.errors,
        )
        _parsed, report = self.import_legacy_text(
            "\n".join(record.raw for record in parsed.records)
            + ("\n" if parsed.records else ""),
            source_id=sid,
        )
        # Re-parse through the text path above would drop error lines; the
        # report only carries merged counts, so attach the file parse result.
        result.report = report
        return result

    def merge_directory(self, directory: str | os.PathLike[str]) -> MergeReport:
        """Merge every shard/legacy file in ``directory``.

        ``*.json`` files are cumulative shards (either ``{"counts": {...}}``
        or a full node shard); ``*.txt/.log/.csv/...`` are legacy line
        files.  A file that cannot be used is isolated in ``skipped`` and
        does not affect the others.  The cache is written once.
        """
        directory = Path(directory)
        report = MergeReport(cache_path=str(self.cache_path))
        with file_lock(self.lock_path):
            cache = self._read_cache_file()
            if directory.exists():
                for source_path in sorted(directory.iterdir()):
                    if not source_path.is_file():
                        continue
                    suffix = source_path.suffix.lower()
                    try:
                        if suffix == ".json":
                            payload = read_json_file(source_path)
                            if isinstance(payload, dict) and isinstance(
                                payload.get("counts"), dict
                            ):
                                counts = {
                                    str(k): int(v) for k, v in payload["counts"].items()
                                }
                            elif isinstance(payload, dict):
                                counts = {str(k): int(v) for k, v in payload.items()}
                            else:
                                raise ValueError("JSON shard must be an object")
                            self._apply_counts_source(
                                cache,
                                report,
                                state_key=f"file:{source_path.name}",
                                display_name=source_path.stem,
                                counts=counts,
                                kind="external_json",
                            )
                            report.merged_sources.append(f"file:{source_path.name}")
                        elif suffix in _LEGACY_SUFFIXES:
                            parsed = read_legacy_file(source_path)
                            if parsed.counts:
                                self._apply_counts_source(
                                    cache,
                                    report,
                                    state_key=f"legacyfile:{source_path.name}",
                                    display_name=source_path.stem,
                                    counts=parsed.counts,
                                    kind="legacy_file",
                                )
                                report.merged_sources.append(
                                    f"legacy_file:{source_path.name}"
                                )
                            if parsed.errors:
                                report.skipped.append(
                                    SkippedSource(
                                        str(source_path),
                                        f"{len(parsed.errors)} unparsed line(s); "
                                        "good lines merged",
                                        "legacy_lines",
                                    )
                                )
                        else:
                            continue
                    except Exception as exc:
                        report.skipped.append(
                            SkippedSource(
                                str(source_path),
                                f"{type(exc).__name__}: {exc}",
                                "external_file",
                            )
                        )
            cache["updated_at"] = utc_now_iso()
            atomic_write_json(self.cache_path, cache)
            self._cache = cache
        report.entries = len(cache.get("entries", {}))
        return report

    # ------------------------------------------------------------- ranking

    def rankings(self, limit: int = TOP_LIMIT_DEFAULT) -> list[RankEntry]:
        """Return the board ordered by count desc, top ``limit`` (default 10).

        Ties on count are ordered by first-seen sequence on the first display
        after opening the store; every subsequent call reverses the tie order
        within equal-count groups, so any tied pair swaps front/back on each
        display.  The flip is display state and does not touch the cache.
        """
        if limit is None:
            limit = TOP_LIMIT_DEFAULT
        limit = max(0, int(limit))
        cache = self._read_cache_file()
        entries = cache.get("entries", {})
        parity = self._display_toggle & 1
        self._display_toggle += 1

        def sort_key(item: tuple[str, dict[str, Any]]) -> tuple[int, int]:
            link, entry = item
            count = -int(entry.get("count", 0))
            seq = int(entry.get("seq", 0))
            tie_seq = seq if parity == 0 else -seq
            return count, tie_seq

        ordered = sorted(entries.items(), key=sort_key)
        if limit:
            ordered = ordered[:limit]
        result: list[RankEntry] = []
        for rank, (link, entry) in enumerate(ordered, start=1):
            sources = entry.get("sources", {})
            result.append(
                RankEntry(
                    link=str(link),
                    count=int(entry.get("count", 0)),
                    seq=int(entry.get("seq", 0)),
                    rank=rank,
                    sources={str(k): int(v) for k, v in sources.items()},
                )
            )
        return result

    # Friendly alias used by callers that think of the board as ``top``.
    def top(self, limit: int = TOP_LIMIT_DEFAULT) -> list[RankEntry]:
        return self.rankings(limit=limit)

    def rank_payload(self, limit: int = TOP_LIMIT_DEFAULT) -> dict[str, Any]:
        """JSON-ready ranking payload for the ``/rank`` endpoint."""
        rows = self.rankings(limit=limit)
        return {
            "ok": True,
            "limit": int(limit),
            "count": len(rows),
            "generated_at": utc_now_iso(),
            "ranks": [row.to_dict() for row in rows],
        }


def merge_directories(
    cache_directory: str | os.PathLike[str],
    *source_directories: str | os.PathLike[str],
) -> MergeReport:
    """Convenience: open a store, merge its nodes and extra source dirs."""
    store = HotRankStore(cache_directory)
    report = store.merge()
    for directory in source_directories:
        extra = store.merge_directory(directory)
        report.applied_batches.extend(extra.applied_batches)
        report.merged_sources.extend(extra.merged_sources)
        report.skipped.extend(extra.skipped)
        for link, delta in extra.changed.items():
            report.changed[link] = report.changed.get(link, 0) + delta
    report.entries = store.stats()["links"]
    return report
