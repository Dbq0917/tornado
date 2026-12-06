"""Demo data and a simulated legacy store for end-to-end checks.

``seed_legacy_system`` writes the on-disk layout of the previous
generation (per-record JSON plus sidecar delete markers and an empty
marker-only tombstone).  The first ``ItemStore`` open migrates it,
which exercises the upgrade path through the real server.
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from soft_delete.store import ItemStore


DEMO_ITEMS: list[tuple[str, dict[str, Any]]] = [
    (
        "note-welcome",
        {
            "title": "欢迎使用可恢复回收站",
            "body": "删除只是打上删除标记，列表和详情都不再展示，但可以随时撤回。",
            "tags": ["guide", "soft-delete"],
        },
    ),
    (
        "note-meeting",
        {
            "title": "周五服务端周会纪要",
            "body": "确认删除走统一存储：列表与详情同一个判定，重启和换实例结论一致。",
            "tags": ["meeting"],
        },
    ),
    (
        "note-idea",
        {
            "title": "恢复接口的幂等设计",
            "body": "恢复按 id 做状态 CAS；重复调用是 no-op，不会带出别的记录，也不会把刚恢复的再删掉。",
            "tags": ["design", "idempotency"],
        },
    ),
    (
        "note-backup",
        {
            "title": "落盘与审计",
            "body": "状态快照原子替换，事件追加到 events.jsonl，进程重启后状态原样回来。",
            "tags": ["durability"],
        },
    ),
]

#: Records produced by the old system, including two historical deletes.
LEGACY_RECORDS: list[tuple[str, dict[str, Any]]] = [
    (
        "legacy-active-1",
        {
            "id": "legacy-active-1",
            "title": "老系统里仍在线的通知",
            "body": "升级后这条应当继续出现在列表和详情中。",
            "created_at": "2026-11-10T02:00:00+00:00",
        },
    ),
    (
        "legacy-deleted-1",
        {
            "id": "legacy-deleted-1",
            "title": "老系统历史删除的公告",
            "body": "旧版本用 deleted/<id>.del 标记删除；升级后必须仍然是已删除。",
            "created_at": "2026-11-01T02:00:00+00:00",
        },
    ),
]


def _write_json(path: Path, payload: Any) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(payload, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")


def seed_legacy_system(store_dir: Path | str) -> Path:
    """Populate ``store_dir`` with a recognisable legacy-v1 layout."""
    root = Path(store_dir)
    items_dir = root / "items"
    deleted_dir = root / "deleted"
    items_dir.mkdir(parents=True, exist_ok=True)
    deleted_dir.mkdir(parents=True, exist_ok=True)

    for record_id, payload in LEGACY_RECORDS:
        _write_json(items_dir / f"{record_id}.json", payload)

    # Timestamp + operator encoded as plain marker text.
    (deleted_dir / "legacy-deleted-1.del").write_text(
        "2026-11-20T08:30:00+08:00\nold-admin\n", encoding="utf-8"
    )
    # Marker-only tombstone: the record document was already removed by
    # the old system; only the empty delete marker survives.
    (deleted_dir / "legacy-ghost-2.del").write_bytes(b"")
    return root


def seed_demo_store(store: "ItemStore") -> dict[str, Any]:
    """Insert the demo records into an empty/new store (idempotent)."""
    created: list[str] = []
    for record_id, payload in DEMO_ITEMS:
        if store.get_record_any(record_id) is None:
            store.create_item(payload, item_id=record_id, by="demo-seed")
            created.append(record_id)

    if store.get_record_any("note-archived") is None:
        store.create_item(
            {
                "title": "升级前就已删除的归档",
                "body": "这是新格式里的历史删除，重启后仍应隐藏。",
            },
            item_id="note-archived",
            by="demo-seed",
        )
        store.delete_item("note-archived", by="demo-seed")
        created.append("note-archived")

    return {"created": created, "status": store.status()}
