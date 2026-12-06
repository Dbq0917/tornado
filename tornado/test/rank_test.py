"""The "rank group" entry point for the hot-rank rebuild.

The full contract suite lives in :mod:`tornado.test.hot_rank_test`
(package ``hot_rank``).  This module is a thin alias so the group can be
run by the short name used in the task brief::

    python3 -m unittest tornado.test.rank_test -v
    python3 -m tornado.test.runtests tornado.test.rank_test
"""

from __future__ import annotations

import unittest

from tornado.test import hot_rank_test as _canonical

# Re-export the test classes for tools that inspect the module namespace.
LegacyLineFormatTests = _canonical.LegacyLineFormatTests
MultiMachineMergeTests = _canonical.MultiMachineMergeTests
TopTenAndTieTests = _canonical.TopTenAndTieTests
BatchOrderingAndDedupTests = _canonical.BatchOrderingAndDedupTests
HttpRankApiTests = _canonical.HttpRankApiTests
CliCommandTests = _canonical.CliCommandTests
SubprocessServerRestartTests = _canonical.SubprocessServerRestartTests
CrossProcessMergeTests = _canonical.CrossProcessMergeTests


def load_tests(
    loader: unittest.TestLoader,
    standard_tests: unittest.TestSuite,
    pattern: str | None,
) -> unittest.TestSuite:
    """Delegate collection to the canonical hot_rank suite."""
    return loader.loadTestsFromModule(_canonical)


if __name__ == "__main__":
    unittest.main(verbosity=2)
