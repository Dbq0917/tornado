"""Exception hierarchy for the soft-delete layer."""

from __future__ import annotations


class SoftDeleteError(Exception):
    """Base class for every failure raised by the soft-delete layer."""


class ItemNotFound(SoftDeleteError):
    """The requested record does not exist or is currently deleted.

    Public detail reads intentionally use one status for both cases so
    that a deleted record cannot be distinguished from a missing one
    through the detail endpoint.
    """


class ItemExists(SoftDeleteError):
    """A record with the same id already exists."""


class StoreCorrupt(SoftDeleteError):
    """The durable store cannot be parsed or recovered."""
