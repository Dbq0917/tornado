"""Exception types for the hot-rank package."""

from __future__ import annotations


class HotRankError(Exception):
    """Base class for all expected hot-rank failures."""


class InvalidBatchError(HotRankError):
    """Raised when a submitted batch or batch item is malformed."""


class CorruptCacheError(HotRankError):
    """Raised when the merged cache cannot be decoded or validated."""

