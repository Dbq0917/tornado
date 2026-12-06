"""Command line entry point: ``python -m hot_rank <command> ...``."""

from __future__ import annotations

import argparse
import json
import sys
from typing import Sequence

from hot_rank.errors import HotRankError
from hot_rank.store import TOP_LIMIT_DEFAULT, HotRankStore


def _print_json(payload: object) -> None:
    json.dump(payload, sys.stdout, ensure_ascii=False, indent=2)
    sys.stdout.write("\n")


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
    prog="hot_rank",
    description="Rebuilt multi-machine hot-link ranking board.",
    )
    parser.add_argument("--dir", required=True, help="shared cache directory")
    sub = parser.add_subparsers(dest="command", required=True)

    serve = sub.add_parser("serve", help="run the Tornado ranking HTTP server")
    serve.add_argument("--host", default="127.0.0.1")
    serve.add_argument("--port", type=int, default=8899)
    serve.add_argument(
        "--no-startup-merge",
        action="store_true",
        help="do not merge pending shards/batches before serving",
    )

    record = sub.add_parser("record", help="count hits into one machine shard")
    record.add_argument("--link", required=True)
    record.add_argument("--count", type=int, default=1)
    record.add_argument("--node", default="default")

    add = sub.add_parser("add", help="count hits directly into the merged cache")
    add.add_argument("--link", required=True)
    add.add_argument("--count", type=int, default=1)

    merge = sub.add_parser("merge", help="merge node shards and pending batches")
    merge.add_argument("--source-dir", action="append", default=[],
                       help="extra directory of shard/legacy files (repeatable)")

    rank = sub.add_parser("rank", help="print the current top ten")
    rank.add_argument("--limit", type=int, default=TOP_LIMIT_DEFAULT)
    rank.add_argument("--json", action="store_true")

    legacy = sub.add_parser("import-legacy", help="import an old line-format file")
    legacy.add_argument("--file", required=True)
    legacy.add_argument("--source-id", default=None)

    batch = sub.add_parser("submit-batch", help="stage a daily change batch JSON")
    batch.add_argument("--file", required=True)
    batch.add_argument("--merge", action="store_true", help="merge after staging")

    sub.add_parser("demo", help="seed a realistic demo directory")
    return parser


def _cmd_serve(args: argparse.Namespace) -> int:
    import tornado.ioloop
    import tornado.httpserver
    import tornado.netutil

    from hot_rank.web import make_app

    store = HotRankStore(args.dir)
    if not args.no_startup_merge:
        report = store.merge()
        print(
            f"[hot_rank] startup merge: applied={len(report.applied_batches)} "
            f"sources={len(report.merged_sources)} skipped={len(report.skipped)}",
            flush=True,
        )
    app = make_app(store=store)
    server = tornado.httpserver.HTTPServer(app)
    sockets = tornado.netutil.bind_sockets(args.port, address=args.host)
    server.add_sockets(sockets)
    actual_port = int(sockets[0].getsockname()[1])
    print(f"[hot_rank] listening on http://{args.host}:{actual_port} dir={args.dir}", flush=True)
    tornado.ioloop.IOLoop.current().start()
    return 0


def _cmd_record(args: argparse.Namespace) -> int:
    store = HotRankStore(args.dir)
    node_total = store.record(args.link, args.count, node=args.node)
    _print_json(
        {
            "ok": True,
            "command": "record",
            "node": args.node,
            "link": args.link,
            "delta": args.count,
            "node_total": node_total,
        }
    )
    return 0


def _cmd_add(args: argparse.Namespace) -> int:
    store = HotRankStore(args.dir)
    total = store.add(args.link, args.count)
    _print_json({"ok": True, "command": "add", "link": args.link, "count": total})
    return 0


def _cmd_merge(args: argparse.Namespace) -> int:
    store = HotRankStore(args.dir)
    report = store.merge()
    payload = report.to_dict()
    for source_dir in args.source_dir:
        extra = store.merge_directory(source_dir)
        payload["merged_sources"].extend(extra.merged_sources)
        payload["skipped"].extend(extra.skipped)
        for link, delta in extra.changed.items():
            payload["changed"][link] = payload["changed"].get(link, 0) + delta
        payload["entries"] = store.stats()["links"]
    _print_json(payload)
    return 0


def _cmd_rank(args: argparse.Namespace) -> int:
    store = HotRankStore(args.dir)
    if args.json:
        _print_json(store.rank_payload(limit=args.limit))
        return 0
    rows = store.rankings(limit=args.limit)
    if not rows:
        print("(榜单为空)")
        return 0
    for row in rows:
        print(f"{row.rank:>2}. {row.count:>8}  {row.link}")
    return 0


def _cmd_import_legacy(args: argparse.Namespace) -> int:
    store = HotRankStore(args.dir)
    result = store.import_legacy_file(args.file, source_id=args.source_id)
    _print_json(result.to_dict())
    return 0


def _cmd_submit_batch(args: argparse.Namespace) -> int:
    from hot_rank.models import Batch

    with open(args.file, "r", encoding="utf-8") as handle:
        batch = Batch.from_dict(json.load(handle))
    store = HotRankStore(args.dir)
    submission = store.submit_batch(batch)
    payload: dict[str, object] = {"ok": True, "submission": submission.to_dict()}
    if args.merge:
        payload["merge"] = store.merge().to_dict()
    _print_json(payload)
    return 0


def _cmd_demo(args: argparse.Namespace) -> int:
    from hot_rank.demo import seed_demo

    info = seed_demo(args.dir)
    _print_json(info)
    return 0


def main(argv: Sequence[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    handlers = {
        "serve": _cmd_serve,
        "record": _cmd_record,
        "add": _cmd_add,
        "merge": _cmd_merge,
        "rank": _cmd_rank,
        "import-legacy": _cmd_import_legacy,
        "submit-batch": _cmd_submit_batch,
        "demo": _cmd_demo,
    }
    try:
        return handlers[args.command](args)
    except (HotRankError, ValueError, OSError) as exc:
        print(f"hot_rank: error: {exc}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
