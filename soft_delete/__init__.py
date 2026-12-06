"""Soft-delete and recovery layer for record-oriented backends.

The package provides a durable, framework-agnostic :class:`ItemStore`
with soft delete, idempotent restore, legacy delete-marker migration
and a Tornado HTTP/CLI front end.  Every read (list and detail) goes
through the same store predicate, so the two API views can never
disagree about whether a record is deleted.
"""

from __future__ import annotations

from soft_delete.demo import seed_demo_store
from soft_delete.errors import (
    ItemExists,
    ItemNotFound,
    SoftDeleteError,
    StoreCorrupt,
)
from soft_delete.legacy import LegacyMigrationReport, discover_legacy
from soft_delete.store import ItemStore, RestoreResult, DeleteResult

__version__ = "1.0.0"

__all__ = [
    "DeleteResult",
    "ItemExists",
    "ItemNotFound",
    "ItemStore",
    "LegacyMigrationReport",
    "RestoreResult",
    "SoftDeleteError",
    "StoreCorrupt",
    "__version__",
    "discover_legacy",
    "seed_demo_store",
]
