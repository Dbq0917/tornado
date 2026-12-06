"""hot_rank — rebuilt multi-machine hot-link ranking board.

The old board only counted on one machine, lost everything on restart and
could not read the legacy ``<link> <count>`` line files.  This package
rebuilds the ranking as a small pipeline:

* every machine keeps its own cumulative shard in ``nodes/<node>.json``
  (``HotRankStore.record``);
* per-day change batches are durably staged with a ``batch_id`` and an
  arrival sequence (``HotRankStore.submit_batch``);
* a locked merge folds every machine shard and every pending batch into one
  atomically replaced ``cache.json`` (``HotRankStore.merge``);
* the legacy line format is parsed tolerantly (``hot_rank.legacy``) and can
  be imported as just another source;
* one corrupt shard/batch/file is reported and skipped while all other
  sources still produce the board;
* ``HotRankStore.rankings`` returns the top ten and alternates the order of
  tied entries on every display;
* batches are deduplicated by id and applied in arrival (first-come) order,
  never by any embedded day/sequence hint.

The Tornado front door is :mod:`hot_rank.web` (``GET /rank`` is the ranking
endpoint) and the command line is :mod:`hot_rank.cli` (``python -m
hot_rank ...``).  The core depends only on the Python standard library.
"""

from __future__ import annotations

from hot_rank.errors import HotRankError, InvalidBatchError
from hot_rank.legacy import (
    parse_legacy_text,
    read_legacy_file,
    split_legacy_line,
)
from hot_rank.models import (
    Batch,
    BatchItem,
    LegacyImportResult,
    LegacyLineError,
    LegacyRecord,
    MergeReport,
    RankEntry,
    SkippedSource,
    SubmitResult,
)
from hot_rank.store import TOP_LIMIT_DEFAULT, HotRankStore

__version__ = "1.0.0"

__all__ = [
    "Batch",
    "BatchItem",
    "HotRankError",
    "HotRankStore",
    "InvalidBatchError",
    "LegacyImportResult",
    "LegacyLineError",
    "LegacyRecord",
    "MergeReport",
    "RankEntry",
    "SkippedSource",
    "SubmitResult",
    "TOP_LIMIT_DEFAULT",
    "parse_legacy_text",
    "read_legacy_file",
    "split_legacy_line",
]
