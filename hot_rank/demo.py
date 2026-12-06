"""Seed a realistic multi-machine demo directory for manual inspection."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

from hot_rank.store import HotRankStore


def seed_demo(directory: str | Path) -> dict[str, Any]:
    """Create the 甲机/乙机 scenario plus a legacy file and a rotten shard."""
    directory = Path(directory)
    directory.mkdir(parents=True, exist_ok=True)
    legacy_dir = directory / "legacy"
    legacy_dir.mkdir(parents=True, exist_ok=True)

    store = HotRankStore(directory)

    headline = "https://hot.example.com/ai-headline"
    # 甲机 counted the headline link ten times ...
    for _ in range(10):
        store.record(headline, 1, node="machine-jia")
    # ... 乙机 only three times; merging restores the full total.
    for _ in range(3):
        store.record(headline, 1, node="machine-yi")

    node_counts: dict[str, dict[str, int]] = {
        "machine-jia": {
            "https://hot.example.com/link-b": 8,
            "https://hot.example.com/link-c": 6,
            "https://hot.example.com/link-d": 4,
            "https://hot.example.com/link-e": 7,
            "https://hot.example.com/link-f": 5,
            "https://hot.example.com/link-g": 3,
            "https://hot.example.com/link-h": 2,
            "https://hot.example.com/link-i": 1,
        },
        "machine-yi": {
            "https://hot.example.com/link-b": 4,
            "https://hot.example.com/link-c": 2,
            "https://hot.example.com/link-d": 4,
            "https://hot.example.com/link-e": 2,
            "https://hot.example.com/link-f": 1,
            "https://hot.example.com/link-g": 2,
            "https://hot.example.com/link-h": 1,
            "https://hot.example.com/link-j": 1,
            "https://hot.example.com/link-k": 1,
        },
    }
    for node, links in node_counts.items():
        for link, count in links.items():
            store.record(link, count, node=node)

    # A mouldy machine shard: merge must skip only this file.
    (directory / "nodes" / "broken-machine.json").write_text(
        '{"node": "broken", "counts": {not json', encoding="utf-8"
    )

    legacy_file = legacy_dir / "old_rank.txt"
    legacy_file.write_text(
        "# 老系统导出的行式榜单：每行一个链接，后缀数字\n"
        "https://legacy.example.com/classic-1 20\n"
        "https://legacy.example.com/classic-2\t11\n"
        "https://hot.example.com/link-c,1\n"
        "这一行没有数字，应当被跳过\n"
        "not-a-link-without-count\n",
        encoding="utf-8",
    )

    merge_report = store.merge()
    legacy_result = store.import_legacy_file(legacy_file)

    return {
        "directory": str(directory),
        "headline": {"link": headline, "jia": 10, "yi": 3, "merged": store.get(headline)},
        "merge": merge_report.to_dict(),
        "legacy": {
            "path": str(legacy_file),
            "records": len(legacy_result.records),
            "errors": len(legacy_result.errors),
        },
        "rank": [row.to_dict() for row in store.rankings(10)],
        "next_rank_call_swaps_ties": [row.to_dict() for row in store.rankings(10)],
    }
