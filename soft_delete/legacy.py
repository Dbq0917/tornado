"""Reading delete markers left by older versions of the backend.

The old system expressed "this record is deleted" in several
incompatible shapes:

* a marker file in a side directory (``deleted/<id>.del``,
  ``trash/<id>.marker``, ``tombstones/<id>`` ...) whose content is
  empty, a timestamp or a small JSON object;
* a suffix marker next to the record file (``<id>.json.deleted``,
  ``<id>.deleted``);
* a delete flag inside the record JSON itself (``deleted`` /
  ``is_deleted`` / ``status == "deleted"`` / a non-null
  ``deleted_at``);
* a plain id list (``deleted_ids.txt``) or a JSON id map
  (``deletions.json``).

:func:`discover_legacy` normalises all of these into
:class:`LegacyMigrationReport`.  :class:`soft_delete.store.ItemStore`
imports the report once and writes a ``migration.json`` ledger, so a
restart never re-imports the old markers and a record restored after
the upgrade stays restored.
"""

from __future__ import annotations

import json
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

#: Canonical state files of the new format that must never be scanned
#: as legacy records.
CANONICAL_FILES = {"state.json", "migration.json"}

#: Directory names that historically held per-record JSON documents.
RECORD_DIRS = ("items", "records", "data", "documents", "entries", "legacy/items", "legacy/records")

#: Directory names that historically held delete marker files.
MARKER_DIRS = (
    "deleted",
    "deletion_markers",
    "delete_markers",
    "deleted_markers",
    "trash",
    "recycle_bin",
    "tombstones",
    ".deleted",
    "markers/deleted",
)

#: File suffixes used for marker files next to records or in root.
MARKER_SUFFIXES = (".deleted", ".marker", ".tombstone", ".del")

#: Plain id-list files.
ID_LIST_FILES = (
    "deleted_ids.txt",
    "deleted.txt",
    "deletion_ids.txt",
    "trash_ids.txt",
    "delete_ids.txt",
)

#: JSON files mapping deleted ids to metadata.
ID_MAP_FILES = ("deletions.json", "deleted.json", "deletion_markers.json", "deleted_markers.json")


@dataclass
class LegacyMigrationReport:
    """Normalised view of a legacy store directory."""

    records: list[dict[str, Any]] = field(default_factory=list)
    deleted_ids: list[str] = field(default_factory=list)
    marker_files: list[str] = field(default_factory=list)
    sources: list[str] = field(default_factory=list)

    def as_ledger(self) -> dict[str, Any]:
        return {
            "source": "legacy-v1-delete-markers",
            "record_count": len(self.records),
            "deleted_ids": sorted(self.deleted_ids),
            "marker_files": sorted(set(self.marker_files)),
            "sources": self.sources,
        }


def _parse_timestamp(value: Any) -> str | None:
    """Best-effort normalisation of a legacy timestamp to ISO-8601 UTC."""
    if value is None:
        return None
    if isinstance(value, (int, float)) and not isinstance(value, bool):
        number = float(value)
        if number > 1e11:  # milliseconds since epoch
            number /= 1000.0
        try:
            return (
                datetime.fromtimestamp(number, tz=timezone.utc).isoformat().replace("+00:00", "Z")
            )
        except (OverflowError, OSError, ValueError):
            return None
    text = str(value).strip()
    if not text:
        return None
    candidate = text[:-1] + "+00:00" if text.endswith("Z") else text
    try:
        parsed = datetime.fromisoformat(candidate)
    except ValueError:
        return text if any(ch.isdigit() for ch in text) else None
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")


def _read_marker_content(path: Path) -> tuple[str | None, str | None]:
    """Return ``(deleted_at, deleted_by)`` encoded by a marker file."""
    try:
        raw = path.read_bytes()
    except OSError:
        return None, None
    if not raw.strip():
        return None, None
    text = raw.decode("utf-8", errors="replace").strip()
    try:
        obj = json.loads(text)
    except (json.JSONDecodeError, ValueError):
        lines = [
            line.strip() for line in text.splitlines() if line.strip() and not line.startswith("#")
        ]
        if not lines:
            return None, None
        timestamp = _parse_timestamp(lines[0])
        by = lines[1] if len(lines) > 1 else None
        return timestamp, by
    if isinstance(obj, dict):
        deleted_at = _parse_timestamp(
            obj.get("deleted_at")
            or obj.get("deletedAt")
            or obj.get("deleted_time")
            or obj.get("timestamp")
            or obj.get("ts")
            or obj.get("time")
        )
        by = obj.get("deleted_by") or obj.get("deletedBy") or obj.get("by") or obj.get("operator")
        return deleted_at, (str(by) if by else None)
    return _parse_timestamp(obj), None


def _record_delete_state(obj: dict[str, Any]) -> tuple[bool, str | None, str | None]:
    """Extract deletion state from a legacy record JSON document."""
    deleted_at = _parse_timestamp(
        obj.get("deleted_at")
        or obj.get("deletedAt")
        or obj.get("delete_time")
        or obj.get("deleted_time")
    )
    by = obj.get("deleted_by") or obj.get("deletedBy") or obj.get("delete_operator")
    flag = obj.get("deleted", obj.get("is_deleted", obj.get("isDeleted", obj.get("delete_flag"))))
    is_deleted = False
    if isinstance(flag, bool):
        is_deleted = flag
    elif isinstance(flag, (int, float)) and not isinstance(flag, bool):
        is_deleted = flag == 1
    elif isinstance(flag, str):
        is_deleted = flag.strip().lower() in {"1", "true", "yes", "deleted", "y"}
    status = obj.get("status") or obj.get("state")
    if isinstance(status, str) and status.strip().lower() in {"deleted", "trashed", "removed"}:
        is_deleted = True
    if deleted_at is not None:
        is_deleted = True
    return is_deleted, deleted_at, (str(by) if by else None)


def _record_id(obj: dict[str, Any], path: Path) -> str:
    for key in ("id", "uid", "record_id", "key"):
        value = obj.get(key)
        if value is not None and str(value).strip():
            return str(value).strip()
    stem = path.name
    for suffix in (".json", ".deleted", ".marker", ".del"):
        if stem.endswith(suffix):
            stem = stem[: -len(suffix)]
            break
    return stem


def _normalise_record(
    record_id: str,
    obj: dict[str, Any],
    *,
    order: int,
    deleted: bool = False,
    deleted_at: str | None = None,
    deleted_by: str | None = None,
) -> dict[str, Any]:
    """Convert a legacy document into the canonical store record shape."""
    was_deleted, flag_ts, flag_by = _record_delete_state(obj)
    if flag_ts is not None and deleted_at is None:
        deleted_at = flag_ts
    if flag_by is not None and deleted_by is None:
        deleted_by = flag_by
    is_deleted = deleted or was_deleted
    data: dict[str, Any] = {}
    for key, value in obj.items():
        if key in {
            "id",
            "uid",
            "record_id",
            "key",
            "deleted",
            "is_deleted",
            "isDeleted",
            "delete_flag",
            "deleted_at",
            "deletedAt",
            "delete_time",
            "deleted_time",
            "deleted_by",
            "deletedBy",
            "delete_operator",
            "status",
            "state",
            "created_at",
            "createdAt",
            "updated_at",
            "updatedAt",
        }:
            continue
        data[key] = value
    created_at = (
        _parse_timestamp(obj.get("created_at") or obj.get("createdAt")) or "1970-01-01T00:00:00Z"
    )
    updated_at = (
        _parse_timestamp(obj.get("updated_at") or obj.get("updatedAt")) or deleted_at or created_at
    )
    return {
        "id": record_id,
        "data": data,
        "created_at": created_at,
        "updated_at": updated_at,
        "deleted": is_deleted,
        "deleted_at": deleted_at if is_deleted else None,
        "deleted_by": deleted_by if is_deleted else None,
        "revision": 1,
        "order": order,
    }


def _iter_json_files(directory: Path) -> list[Path]:
    if not directory.is_dir():
        return []
    return sorted(p for p in directory.iterdir() if p.is_file() and p.suffix == ".json")


def discover_legacy(root: Path | str) -> LegacyMigrationReport | None:
    """Discover and normalise every legacy delete marker under ``root``.

    Returns ``None`` when no legacy artefacts are present.  The scan is
    read-only; the caller (the store) decides when to import.
    """
    root = Path(root)
    report = LegacyMigrationReport()
    records: dict[str, dict[str, Any]] = {}
    marker_state: dict[str, tuple[str | None, str | None, str]] = {}
    order = 0

    def ensure_record(record_id: str) -> dict[str, Any]:
        nonlocal order
        if record_id not in records:
            order += 1
            records[record_id] = _normalise_record(record_id, {}, order=order)
        return records[record_id]

    def apply_marker(record_id: str, path: Path, *, implicit_ts: str | None = None) -> None:
        ts, by = _read_marker_content(path)
        if ts is None:
            ts = implicit_ts
        marker_state[record_id] = (
            ts,
            by,
            str(path.relative_to(root)) if path.is_relative_to(root) else path.name,
        )
        report.marker_files.append(
            str(path.relative_to(root)) if path.is_relative_to(root) else path.name
        )
        ensure_record(record_id)

    # 1) Per-record JSON documents (root plus known record directories).
    record_dirs: list[Path] = [root]
    for name in RECORD_DIRS:
        record_dirs.append(root / name)
    seen_dirs: set[Path] = set()
    for directory in record_dirs:
        try:
            resolved = directory.resolve()
        except OSError:
            resolved = directory
        if resolved in seen_dirs or not directory.is_dir():
            continue
        seen_dirs.add(resolved)
        for path in _iter_json_files(directory):
            if directory == root and (path.name in CANONICAL_FILES or path.name in ID_MAP_FILES):
                continue
            try:
                obj = json.loads(path.read_text(encoding="utf-8"))
            except (json.JSONDecodeError, OSError, UnicodeDecodeError):
                continue
            if not isinstance(obj, dict):
                continue
            record_id = _record_id(obj, path)
            order += 1
            records[record_id] = _normalise_record(record_id, obj, order=order)
            rel = str(path.relative_to(root)) if path.is_relative_to(root) else path.name
            report.sources.append(f"record:{rel}")
            # Suffix markers sitting next to the document.
            for suffix in MARKER_SUFFIXES:
                sibling = Path(str(path) + suffix)
                if sibling.is_file():
                    apply_marker(record_id, sibling)

    # 2) Dedicated marker directories.
    for dirname in MARKER_DIRS:
        directory = root / dirname
        if not directory.is_dir():
            continue
        for path in sorted(directory.rglob("*")):
            if not path.is_file():
                continue
            stem = path.name
            for suffix in MARKER_SUFFIXES:
                if stem.endswith(suffix):
                    stem = stem[: -len(suffix)]
                    break
            if not stem or stem == path.name and path.suffix == ".json":
                # A JSON marker whose stem is a real id file name.
                if path.suffix == ".json":
                    stem = path.stem
            apply_marker(stem, path)
        report.sources.append(f"marker-dir:{dirname}")

    # 3) Marker files lying directly in the root.
    if root.is_dir():
        for path in sorted(root.iterdir()):
            if not path.is_file():
                continue
            name = path.name
            for suffix in MARKER_SUFFIXES:
                if name.endswith(suffix):
                    apply_marker(name[: -len(suffix)], path)
                    break

    # 4) Plain id lists.
    for list_name in ID_LIST_FILES:
        path = root / list_name
        if not path.is_file():
            continue
        try:
            lines = path.read_text(encoding="utf-8").splitlines()
        except OSError:
            continue
        for line in lines:
            line = line.strip()
            if not line or line.startswith("#"):
                continue
            tokens = line.replace(",", " ").split()
            record_id = tokens[0]
            implicit_ts = _parse_timestamp(tokens[1]) if len(tokens) > 1 else None
            marker_state[record_id] = (implicit_ts, None, list_name)
            ensure_record(record_id)
        report.sources.append(f"id-list:{list_name}")

    # 5) JSON id maps.
    for map_name in ID_MAP_FILES:
        path = root / map_name
        if not path.is_file():
            continue
        try:
            obj = json.loads(path.read_text(encoding="utf-8"))
        except (json.JSONDecodeError, OSError):
            continue
        entries: dict[str, Any] = {}
        if isinstance(obj, dict):
            if isinstance(obj.get("deleted_ids"), list):
                for record_id in obj["deleted_ids"]:
                    entries[str(record_id)] = {}
            else:
                entries = {str(k): v for k, v in obj.items() if not k.startswith("_")}
        for record_id, meta in entries.items():
            ts = by = None
            if isinstance(meta, dict):
                ts = _parse_timestamp(
                    meta.get("deleted_at")
                    or meta.get("deletedAt")
                    or meta.get("timestamp")
                    or meta.get("ts")
                )
                by_value = meta.get("deleted_by") or meta.get("by")
                by = str(by_value) if by_value else None
            elif isinstance(meta, str):
                ts = _parse_timestamp(meta)
            marker_state[record_id] = (ts, by, map_name)
            ensure_record(record_id)
        report.sources.append(f"id-map:{map_name}")

    # Apply marker state on top of discovered records.
    for record_id, (ts, by, _source) in marker_state.items():
        record = records.get(record_id)
        if record is None:
            record = _normalise_record(record_id, {}, order=len(records) + 1)
            records[record_id] = record
        record["deleted"] = True
        if ts and not record.get("deleted_at"):
            record["deleted_at"] = ts
        elif not record.get("deleted_at"):
            record["deleted_at"] = None
        if by and not record.get("deleted_by"):
            record["deleted_by"] = by

    if not records and not report.marker_files and not report.sources:
        return None

    report.records = sorted(records.values(), key=lambda item: item.get("order", 0))
    report.deleted_ids = sorted(record["id"] for record in report.records if record.get("deleted"))
    # De-duplicate marker file list while preserving order.
    report.marker_files = list(dict.fromkeys(report.marker_files))
    report.sources = list(dict.fromkeys(report.sources))
    return report


def is_legacy_store(root: Path | str) -> bool:
    """Return whether ``root`` contains any recognised legacy artefact."""
    return discover_legacy(root) is not None
