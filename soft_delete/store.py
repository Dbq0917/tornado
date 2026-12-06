"""Durable soft-delete store with idempotent recovery.

Consistency model
-----------------

* The current state is a single atomically replaced ``state.json``
  snapshot (temp file + ``fsync`` + ``os.replace`` + directory
  fsync).  Readers never observe a half-written snapshot.
* Mutations take a cross-process ``flock`` on ``store.lock`` and
  re-read the committed snapshot inside the lock, so two processes (or
  two server instances) deleting/restoring the same id serialise and
  converge instead of overwriting each other.
* An append-only ``events.jsonl`` audit log records every real state
  transition and can rebuild the snapshot if it is damaged.
* Long-lived readers notice commits from other instances through the
  snapshot's ``(device, inode, mtime, size)`` signature; an atomic
  replace always changes the inode.
* Delete and restore are compare-and-set transitions on one record
  id.  Repeating a call is a no-op: it never writes, never touches
  other records and a restore never toggles a restored record back to
  deleted.

List and detail reads both go through :meth:`ItemStore.list_items` /
:meth:`ItemStore.get_item`, which apply the same
``record["deleted"]`` predicate.
"""

from __future__ import annotations

import contextlib
import fcntl
import json
import os
import tempfile
import threading
import time
import uuid
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Iterator

from soft_delete.errors import ItemExists, ItemNotFound, StoreCorrupt
from soft_delete.legacy import LegacyMigrationReport, discover_legacy

STATE_FILE = "state.json"
EVENTS_FILE = "events.jsonl"
MIGRATION_FILE = "migration.json"
LOCK_FILE = "store.lock"
FORMAT_VERSION = "soft-delete/v2"

#: Keys that describe lifecycle state and must never be supplied by
#: clients inside a record payload.
RESERVED_KEYS = {
    "id",
    "data",
    "created_at",
    "updated_at",
    "deleted",
    "deleted_at",
    "deleted_by",
    "revision",
    "order",
}


def now_iso() -> str:
    """Current UTC time as a sortable ISO-8601 string ending in ``Z``."""
    return datetime.now(timezone.utc).isoformat(timespec="microseconds").replace("+00:00", "Z")


def fsync_directory(directory: Path) -> None:
    """Best-effort fsync of a directory so a rename is durable."""
    try:
        flags = os.O_RDONLY | getattr(os, "O_DIRECTORY", 0)
        fd = os.open(str(directory), flags)
    except OSError:
        return
    try:
        os.fsync(fd)
    except OSError:
        pass
    finally:
        os.close(fd)


def atomic_write_json(path: Path, payload: Any) -> None:
    """Write JSON to ``path`` via temp file + fsync + atomic replace."""
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp_name = tempfile.mkstemp(prefix=f".{path.name}.", suffix=".tmp", dir=str(path.parent))
    tmp_path = Path(tmp_name)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as handle:
            json.dump(payload, handle, ensure_ascii=False, indent=2)
            handle.write("\n")
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(tmp_path, path)
        fsync_directory(path.parent)
    except BaseException:
        with contextlib.suppress(OSError):
            tmp_path.unlink()
        raise


def public_view(record: dict[str, Any]) -> dict[str, Any]:
    """Build the API representation of a canonical record."""
    view: dict[str, Any] = {"id": record["id"], **(record.get("data") or {})}
    view["created_at"] = record["created_at"]
    view["updated_at"] = record["updated_at"]
    view["deleted"] = bool(record["deleted"])
    # Always expose the tombstone fields so API consumers see one stable
    # shape; they are null for active records.
    view["deleted_at"] = record.get("deleted_at")
    view["deleted_by"] = record.get("deleted_by")
    return view


@dataclass(frozen=True)
class DeleteResult:
    """Outcome of :meth:`ItemStore.delete_item`."""

    id: str
    changed: bool
    record: dict[str, Any]


@dataclass(frozen=True)
class RestoreResult:
    """Outcome of :meth:`ItemStore.restore_item`."""

    id: str
    changed: bool
    record: dict[str, Any]


class ItemStore:
    """File-backed soft-delete repository for arbitrary JSON records."""

    def __init__(self, store: os.PathLike[str] | str) -> None:
        self.root = Path(store)
        self.root.mkdir(parents=True, exist_ok=True)
        self._lock_handle = open(self.root / LOCK_FILE, "a+", encoding="utf-8")
        self._thread_lock = threading.RLock()
        self._records: dict[str, dict[str, Any]] = {}
        self._seq = 0
        self._signature: tuple[Any, ...] | None = None
        self._migration: dict[str, Any] | None = None
        self._initial_load()

    # ------------------------------------------------------------------
    # Lifecycle and locking
    # ------------------------------------------------------------------

    def close(self) -> None:
        """Release the cross-process lock handle."""
        with contextlib.suppress(OSError):
            self._lock_handle.close()

    def __enter__(self) -> "ItemStore":
        return self

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        self.close()

    @contextlib.contextmanager
    def _file_lock(self, *, timeout: float = 15.0) -> Iterator[None]:
        """Exclusive cross-process lock, retried instead of failing fast."""
        deadline = time.monotonic() + timeout
        while True:
            try:
                fcntl.flock(self._lock_handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
                break
            except BlockingIOError:
                if time.monotonic() >= deadline:
                    raise TimeoutError(f"timed out waiting for store lock: {self.root}")
                time.sleep(0.01)
        try:
            yield
        finally:
            fcntl.flock(self._lock_handle.fileno(), fcntl.LOCK_UN)

    def _state_path(self) -> Path:
        return self.root / STATE_FILE

    def _signature_of(self, path: Path | None = None) -> tuple[Any, ...] | None:
        target = path or self._state_path()
        try:
            stat = target.stat()
        except OSError:
            return None
        return (stat.st_dev, stat.st_ino, stat.st_mtime_ns, stat.st_size)

    def _read_json_file(self, name: str) -> dict[str, Any] | None:
        path = self.root / name
        if not path.is_file():
            return None
        try:
            value = json.loads(path.read_text(encoding="utf-8"))
        except (json.JSONDecodeError, OSError) as exc:
            raise StoreCorrupt(f"{name} is unreadable: {exc}") from exc
        return value if isinstance(value, dict) else None

    # ------------------------------------------------------------------
    # Loading, migration and recovery
    # ------------------------------------------------------------------

    def _apply_state(self, state: dict[str, Any]) -> None:
        records = state.get("records")
        if not isinstance(records, list):
            raise StoreCorrupt("state.json has no records list")
        self._records = {
            str(record["id"]): record
            for record in records
            if isinstance(record, dict) and "id" in record
        }
        self._seq = int(state.get("seq", 0) or 0)

    def _replay_events(self) -> dict[str, Any] | None:
        """Rebuild state from the append-only event log."""
        events_path = self.root / EVENTS_FILE
        if not events_path.is_file():
            return None
        records: dict[str, dict[str, Any]] = {}
        seq = 0
        try:
            lines = events_path.read_text(encoding="utf-8").splitlines()
        except OSError:
            return None
        for line in lines:
            line = line.strip()
            if not line:
                continue
            try:
                event = json.loads(line)
            except json.JSONDecodeError:
                continue
            seq = max(seq, int(event.get("seq", 0) or 0))
            kind = event.get("type")
            if kind in ("created", "seeded") and isinstance(event.get("record"), dict):
                record = event["record"]
                records[str(record["id"])] = record
            elif kind == "legacy_migrated" and isinstance(event.get("records"), list):
                for record in event["records"]:
                    if isinstance(record, dict) and "id" in record:
                        records[str(record["id"])] = record
            elif kind == "deleted":
                record = records.get(str(event.get("id")))
                if record is not None:
                    record["deleted"] = True
                    record["deleted_at"] = event.get("deleted_at")
                    record["deleted_by"] = event.get("by")
            elif kind == "restored":
                record = records.get(str(event.get("id")))
                if record is not None:
                    record["deleted"] = False
                    record["deleted_at"] = None
                    record["deleted_by"] = None
        return {"format": FORMAT_VERSION, "seq": seq, "records": list(records.values())}

    def _read_committed_state(self) -> dict[str, Any]:
        """Read the snapshot, recovering from the event log if needed."""
        state_path = self._state_path()
        if state_path.is_file():
            try:
                state = json.loads(state_path.read_text(encoding="utf-8"))
            except (json.JSONDecodeError, OSError) as exc:
                recovered = self._replay_events()
                if recovered is None:
                    raise StoreCorrupt(
                        f"state.json is damaged and no event log exists: {exc}"
                    ) from exc
                atomic_write_json(state_path, recovered)
                return recovered
            if isinstance(state, dict) and isinstance(state.get("records"), list):
                return state
            recovered = self._replay_events()
            if recovered is not None:
                atomic_write_json(state_path, recovered)
                return recovered
            raise StoreCorrupt("state.json has an unsupported shape")
        recovered = self._replay_events()
        if recovered is not None:
            return recovered
        return {"format": FORMAT_VERSION, "seq": 0, "records": []}

    def _write_migration_ledger(self, report: LegacyMigrationReport) -> None:
        ledger = report.as_ledger()
        ledger["migrated_at"] = now_iso()
        atomic_write_json(self.root / MIGRATION_FILE, ledger)
        self._migration = ledger

    def _initial_load(self) -> None:
        with self._thread_lock:
            with self._file_lock():
                migration = self._read_json_file(MIGRATION_FILE)
                if (self.root / STATE_FILE).is_file():
                    self._apply_state(self._read_committed_state())
                    self._migration = migration
                    self._signature = self._signature_of()
                    return

                report = discover_legacy(self.root)
                if report is not None and report.records:
                    self._records = {record["id"]: record for record in report.records}
                    self._seq = max(int(record.get("order", 0)) for record in report.records)
                    event = {
                        "seq": self._next_seq_locked(),
                        "ts": now_iso(),
                        "type": "legacy_migrated",
                        "report": report.as_ledger(),
                        "records": list(self._records.values()),
                    }
                    self._append_event_locked(event)
                    self._persist_state_locked()
                    self._write_migration_ledger(report)
                else:
                    self._records = {}
                    self._seq = 0
                    self._persist_state_locked()
                self._signature = self._signature_of()

    def _sync_from_disk(self) -> None:
        """Refresh the in-memory snapshot when another instance committed."""
        with self._thread_lock:
            signature = self._signature_of()
            if signature is not None and signature == self._signature:
                return
            self._apply_state(self._read_committed_state())
            self._signature = signature or self._signature_of()
            migration = self._read_json_file(MIGRATION_FILE)
            if migration is not None:
                self._migration = migration

    # ------------------------------------------------------------------
    # Persistence primitives (callers hold the thread lock and, for
    # mutations, the file lock)
    # ------------------------------------------------------------------

    def _next_seq_locked(self) -> int:
        self._seq += 1
        return self._seq

    def _append_event_locked(self, event: dict[str, Any]) -> None:
        event.setdefault("ts", now_iso())
        with (self.root / EVENTS_FILE).open("a", encoding="utf-8") as handle:
            handle.write(json.dumps(event, ensure_ascii=False, sort_keys=True) + "\n")
            handle.flush()
            os.fsync(handle.fileno())

    def _persist_state_locked(self) -> None:
        state = {
            "format": FORMAT_VERSION,
            "seq": self._seq,
            "records": list(self._records.values()),
        }
        atomic_write_json(self._state_path(), state)

    def _reload_latest_locked(self) -> None:
        self._apply_state(self._read_committed_state())

    # ------------------------------------------------------------------
    # Reads — list and detail share this exact predicate
    # ------------------------------------------------------------------

    def _ordered_records(self) -> list[dict[str, Any]]:
        return sorted(
            self._records.values(), key=lambda record: (int(record.get("order", 0)), record["id"])
        )

    def list_items(self, *, include_deleted: bool = False) -> list[dict[str, Any]]:
        """Return public views of active records (the main list API)."""
        self._sync_from_disk()
        return [
            public_view(record)
            for record in self._ordered_records()
            if include_deleted or not record["deleted"]
        ]

    def list_trash(self) -> list[dict[str, Any]]:
        """Return public views of deleted records, newest deletion first."""
        self._sync_from_disk()
        deleted = [record for record in self._ordered_records() if record["deleted"]]
        deleted.sort(
            key=lambda record: (record.get("deleted_at") or "", record["id"]), reverse=True
        )
        return [public_view(record) for record in deleted]

    def get_item(self, item_id: str) -> dict[str, Any]:
        """Return the active public view of one record.

        A deleted record raises :class:`ItemNotFound` exactly like an
        unknown id, so the detail endpoint never contradicts the list.
        """
        self._sync_from_disk()
        record = self._records.get(str(item_id))
        if record is None or record["deleted"]:
            raise ItemNotFound(str(item_id))
        return public_view(record)

    def get_record_any(self, item_id: str) -> dict[str, Any] | None:
        """Return the raw canonical record regardless of deletion state."""
        self._sync_from_disk()
        record = self._records.get(str(item_id))
        return dict(record) if record is not None else None

    def event_log(self) -> list[dict[str, Any]]:
        """Return the audit events (tests and diagnostics)."""
        path = self.root / EVENTS_FILE
        if not path.is_file():
            return []
        events: list[dict[str, Any]] = []
        for line in path.read_text(encoding="utf-8").splitlines():
            line = line.strip()
            if line:
                with contextlib.suppress(json.JSONDecodeError):
                    events.append(json.loads(line))
        return events

    def migration_report(self) -> dict[str, Any] | None:
        self._sync_from_disk()
        return self._migration

    def status(self) -> dict[str, Any]:
        """Return store counts and migration state for health/CLI."""
        self._sync_from_disk()
        total = len(self._records)
        deleted = sum(1 for record in self._records.values() if record["deleted"])
        return {
            "ok": True,
            "store": str(self.root),
            "format": FORMAT_VERSION,
            "total": total,
            "active": total - deleted,
            "deleted": deleted,
            "migrated_legacy": self._migration is not None,
            "migration": self._migration,
        }

    # ------------------------------------------------------------------
    # Writes
    # ------------------------------------------------------------------

    def create_item(
        self,
        data: dict[str, Any] | None = None,
        *,
        item_id: str | None = None,
        by: str | None = None,
    ) -> dict[str, Any]:
        """Create a new active record and return its public view."""
        payload = dict(data or {})
        if item_id is None:
            item_id = payload.pop("id", None) or payload.pop("uid", None) or uuid.uuid4().hex[:12]
        item_id = str(item_id)
        clean_data = {key: value for key, value in payload.items() if key not in RESERVED_KEYS}
        with self._thread_lock:
            with self._file_lock():
                self._reload_latest_locked()
                if item_id in self._records:
                    raise ItemExists(item_id)
                now = now_iso()
                order = (
                    max(
                        (int(record.get("order", 0)) for record in self._records.values()),
                        default=0,
                    )
                    + 1
                )
                record: dict[str, Any] = {
                    "id": item_id,
                    "data": clean_data,
                    "created_at": now,
                    "updated_at": now,
                    "deleted": False,
                    "deleted_at": None,
                    "deleted_by": None,
                    "revision": 1,
                    "order": order,
                }
                self._records[item_id] = record
                self._append_event_locked(
                    {
                        "seq": self._next_seq_locked(),
                        "ts": now,
                        "type": "created",
                        "id": item_id,
                        "by": by,
                        "record": dict(record),
                    }
                )
                self._persist_state_locked()
                self._signature = self._signature_of()
                return public_view(record)

    def delete_item(self, item_id: str, *, by: str | None = None) -> DeleteResult:
        """Soft-delete one record.

        Deleting an already-deleted or concurrently-deleted record is
        an idempotent no-op returning ``changed=False``; an unknown id
        raises :class:`ItemNotFound`.
        """
        item_id = str(item_id)
        with self._thread_lock:
            with self._file_lock():
                self._reload_latest_locked()
                record = self._records.get(item_id)
                if record is None:
                    raise ItemNotFound(item_id)
                if record["deleted"]:
                    return DeleteResult(item_id, False, public_view(record))
                now = now_iso()
                record["deleted"] = True
                record["deleted_at"] = now
                record["deleted_by"] = by
                record["revision"] = int(record.get("revision", 1)) + 1
                record["updated_at"] = now
                self._append_event_locked(
                    {
                        "seq": self._next_seq_locked(),
                        "ts": now,
                        "type": "deleted",
                        "id": item_id,
                        "by": by,
                        "deleted_at": now,
                    }
                )
                self._persist_state_locked()
                self._signature = self._signature_of()
                return DeleteResult(item_id, True, public_view(record))

    def restore_item(self, item_id: str, *, by: str | None = None) -> RestoreResult:
        """Restore one deleted record.

        The transition is a direct set-to-active compare-and-set on
        this id: repeated calls are no-ops (``changed=False``), a
        second restore never toggles the record back to deleted, and no
        other record is ever touched.
        """
        item_id = str(item_id)
        with self._thread_lock:
            with self._file_lock():
                self._reload_latest_locked()
                record = self._records.get(item_id)
                if record is None:
                    raise ItemNotFound(item_id)
                if not record["deleted"]:
                    return RestoreResult(item_id, False, public_view(record))
                now = now_iso()
                record["deleted"] = False
                record["deleted_at"] = None
                record["deleted_by"] = None
                record["revision"] = int(record.get("revision", 1)) + 1
                record["updated_at"] = now
                self._append_event_locked(
                    {
                        "seq": self._next_seq_locked(),
                        "ts": now,
                        "type": "restored",
                        "id": item_id,
                        "by": by,
                    }
                )
                self._persist_state_locked()
                self._signature = self._signature_of()
                return RestoreResult(item_id, True, public_view(record))
