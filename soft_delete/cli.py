"""Command line interface for the soft-delete layer.

Examples::

    python -m soft_delete serve --store /srv/items --port 8123 --seed-demo
    python -m soft_delete list  --store /srv/items
    python -m soft_delete trash --store /srv/items
    python -m soft_delete delete  --store /srv/items note-1
    python -m soft_delete restore --store /srv/items note-1
    python -m soft_delete state  --store /srv/items

The store path defaults to ``$SOFT_DELETE_STORE``, then
``$SD_STORE``, then ``./.soft-delete-store``.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
from pathlib import Path
from typing import Sequence

from soft_delete.demo import seed_demo_store, seed_legacy_system
from soft_delete.store import ItemStore


def default_store() -> str:
    return (
        os.environ.get("SOFT_DELETE_STORE")
        or os.environ.get("SD_STORE")
        or str(Path.cwd() / ".soft-delete-store")
    )


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="python -m soft_delete",
        description="Durable soft-delete store with idempotent restore and a Tornado API.",
    )
    parser.add_argument("--store", default=None, help="store directory")
    subparsers = parser.add_subparsers(dest="command")

    common = argparse.ArgumentParser(add_help=False)
    common.add_argument("--store", default=None, help="store directory")

    serve = subparsers.add_parser("serve", help="run the Tornado HTTP service", parents=[common])
    serve.add_argument("--host", default="127.0.0.1", help="bind host")
    serve.add_argument("--port", type=int, default=8123, help="bind port")
    serve.add_argument(
        "--seed-demo",
        action="store_true",
        help="seed demo records and a legacy marker layout when the store is new",
    )

    subparsers.add_parser("state", help="print store status as JSON", parents=[common])

    list_parser = subparsers.add_parser("list", help="list active records", parents=[common])
    list_parser.add_argument(
        "--include-deleted", action="store_true", help="include deleted records"
    )

    subparsers.add_parser("trash", help="list deleted records", parents=[common])

    create_parser = subparsers.add_parser(
        "create", help="create a record from a JSON object", parents=[common]
    )
    create_parser.add_argument("--id", default=None, help="explicit record id")
    create_parser.add_argument("--data", default="{}", help="record payload as a JSON string")

    delete_parser = subparsers.add_parser("delete", help="soft-delete one record", parents=[common])
    delete_parser.add_argument("item_id")
    delete_parser.add_argument("--by", default=None)

    restore_parser = subparsers.add_parser(
        "restore", help="restore one record (idempotent)", parents=[common]
    )
    restore_parser.add_argument("item_id")
    restore_parser.add_argument("--by", default=None)

    return parser


def _resolve_store(args: argparse.Namespace) -> str:
    return getattr(args, "store", None) or default_store()


def _print_json(payload: object) -> None:
    print(json.dumps(payload, ensure_ascii=False, indent=2))


def serve_command(args: argparse.Namespace) -> int:
    store_path = _resolve_store(args)
    if getattr(args, "seed_demo", False):
        store_dir = Path(store_path)
        has_canonical = (store_dir / "state.json").is_file() or (
            store_dir / "migration.json"
        ).is_file()
        has_legacy = (
            any(store_dir.glob("deleted/*.del")) or (store_dir / "deleted_ids.txt").is_file()
        )
        if not has_canonical and not has_legacy:
            # Write the old-generation layout first so opening the store
            # exercises the legacy marker migration on first boot.
            seed_legacy_system(store_dir)
    store = ItemStore(store_path)
    if getattr(args, "seed_demo", False):
        seed_demo_store(store)
    try:
        from soft_delete.web import serve_forever

        serve_forever(store, host=args.host, port=int(args.port))
    finally:
        store.close()
    return 0


def state_command(args: argparse.Namespace) -> int:
    with ItemStore(_resolve_store(args)) as store:
        _print_json(store.status())
    return 0


def list_command(args: argparse.Namespace) -> int:
    with ItemStore(_resolve_store(args)) as store:
        items = store.list_items(include_deleted=bool(getattr(args, "include_deleted", False)))
        _print_json({"ok": True, "items": items, "count": len(items)})
    return 0


def trash_command(args: argparse.Namespace) -> int:
    with ItemStore(_resolve_store(args)) as store:
        items = store.list_trash()
        _print_json({"ok": True, "items": items, "count": len(items)})
    return 0


def create_command(args: argparse.Namespace) -> int:
    try:
        data = json.loads(args.data or "{}")
    except json.JSONDecodeError as exc:
        print(f"ERROR: --data is not valid JSON: {exc}", file=sys.stderr)
        return 2
    if not isinstance(data, dict):
        print("ERROR: --data must be a JSON object", file=sys.stderr)
        return 2
    with ItemStore(_resolve_store(args)) as store:
        try:
            item = store.create_item(data, item_id=args.id)
        except Exception as exc:  # noqa: BLE001 - CLI surfaces any domain error
            print(f"ERROR: {exc}", file=sys.stderr)
            return 1
        _print_json({"ok": True, "item": item})
    return 0


def delete_command(args: argparse.Namespace) -> int:
    with ItemStore(_resolve_store(args)) as store:
        try:
            result = store.delete_item(args.item_id, by=args.by)
        except Exception as exc:  # noqa: BLE001
            print(f"ERROR: {exc}", file=sys.stderr)
            return 1
        _print_json({"ok": True, "id": result.id, "changed": result.changed, "item": result.record})
    return 0


def restore_command(args: argparse.Namespace) -> int:
    with ItemStore(_resolve_store(args)) as store:
        try:
            result = store.restore_item(args.item_id, by=args.by)
        except Exception as exc:  # noqa: BLE001
            print(f"ERROR: {exc}", file=sys.stderr)
            return 1
        _print_json(
            {"ok": True, "id": result.id, "restored": result.changed, "item": result.record}
        )
    return 0


def main(argv: Sequence[str] | None = None) -> int:
    raw_args = list(sys.argv[1:] if argv is None else argv)
    if raw_args and raw_args[0] in {"--host", "--port", "--seed-demo"}:
        raw_args = ["serve", *raw_args]
    parser = build_parser()
    args = parser.parse_args(raw_args)
    command = args.command or "serve"
    if command == "serve":
        if not hasattr(args, "host"):
            args.host = "127.0.0.1"
            args.port = 8123
            args.seed_demo = False
        return serve_command(args)
    handlers = {
        "state": state_command,
        "list": list_command,
        "trash": trash_command,
        "create": create_command,
        "delete": delete_command,
        "restore": restore_command,
    }
    handler = handlers.get(command)
    if handler is None:
        parser.error(f"unknown command: {command}")
        return 2
    return handler(args)
