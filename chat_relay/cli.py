"""Command line interface for the chat relay.

Examples
--------

``python -m chat_relay serve --store /tmp/cr --port 8231 --seed-demo``
``python -m chat_relay publish --store /tmp/cr --ticket WO-1 --content "你好"``
``python -m chat_relay list --store /tmp/cr --ticket WO-1 --after 3``
``python -m chat_relay ack --store /tmp/cr --ticket WO-1 --sub win-1 --seq 6``
``python -m chat_relay import-legacy --store /tmp/cr --ticket WO-1 --file old.txt``
``python -m chat_relay seed --store /tmp/cr``
"""

from __future__ import annotations

import argparse
import json
import os
import sys
from pathlib import Path
from typing import Sequence

from chat_relay.demo import seed_demo
from chat_relay.legacy import import_legacy_file
from chat_relay.relay import ChatRelay

DEFAULT_STORE = os.environ.get("CHAT_RELAY_STORE", "./.chat-relay-store")


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="python -m chat_relay",
        description="Reliable customer-service chat relay: backfill, dedup, "
        "ordering, restart resume, legacy line storage and bad-record isolation.",
    )
    parser.add_argument(
        "--store",
        default=DEFAULT_STORE,
        help="store directory (default: $CHAT_RELAY_STORE or ./.chat-relay-store)",
    )
    sub = parser.add_subparsers(dest="command", required=True)

    # --store is accepted both before and after the subcommand (the test
    # subprocess invokes ``serve --store ...``).  SUPPRESS lets the value
    # parsed on the main parser win when the flag appears before the command.
    store_parent = argparse.ArgumentParser(add_help=False)
    store_parent.add_argument(
        "--store",
        default=argparse.SUPPRESS,
        help="store directory (default: $CHAT_RELAY_STORE or ./.chat-relay-store)",
    )

    serve = sub.add_parser("serve", parents=[store_parent], help="run the Tornado HTTP/WS server")
    serve.add_argument("--host", default="127.0.0.1")
    serve.add_argument("--port", type=int, default=8231)
    serve.add_argument(
        "--seed-demo", action="store_true", help="seed the demo scenario before serving"
    )

    seed = sub.add_parser(
        "seed", parents=[store_parent], help="write the demo scenario into the store"
    )

    publish = sub.add_parser(
        "publish", parents=[store_parent], help="append one message to a ticket"
    )
    publish.add_argument("--ticket", required=True)
    publish.add_argument("--content", required=True)
    publish.add_argument("--id", dest="message_id", default=None, help="idempotency key")
    publish.add_argument("--sender", default=None)
    publish.add_argument("--type", dest="msg_type", default=None)

    list_cmd = sub.add_parser(
        "list", parents=[store_parent], help="list ticket messages after --after"
    )
    list_cmd.add_argument("--ticket", required=True)
    list_cmd.add_argument("--after", type=int, default=0)
    list_cmd.add_argument("--limit", type=int, default=None)

    state = sub.add_parser(
        "state",
        parents=[store_parent],
        help="show ticket state (head, corrupt lines, cursors)",
    )
    state.add_argument("--ticket", required=True)

    cursor = sub.add_parser(
        "cursor", parents=[store_parent], help="show a subscriber's durable cursor"
    )
    cursor.add_argument("--ticket", required=True)
    cursor.add_argument("--sub", required=True)

    ack = sub.add_parser("ack", parents=[store_parent], help="persist a subscriber cursor")
    ack.add_argument("--ticket", required=True)
    ack.add_argument("--sub", required=True)
    ack.add_argument("--seq", type=int, required=True)
    ack.add_argument("--link-id", default=None)

    import_cmd = sub.add_parser(
        "import-legacy",
        parents=[store_parent],
        help="import an old line-based seq+content file",
    )
    import_cmd.add_argument("--ticket", required=True)
    import_cmd.add_argument("--file", required=True)
    import_cmd.add_argument("--sender", default="unknown")
    import_cmd.add_argument("--type", dest="msg_type", default="text")
    import_cmd.add_argument("--force", action="store_true")

    tickets = sub.add_parser("tickets", parents=[store_parent], help="list all tickets")
    return parser


def _print_json(payload: object) -> None:
    json.dump(payload, sys.stdout, ensure_ascii=False, indent=2)
    sys.stdout.write("\n")


def main(argv: Sequence[str] | None = None) -> int:
    parser = _build_parser()
    args = parser.parse_args(argv)
    store = Path(args.store)

    if args.command == "serve":
        if args.seed_demo:
            _print_json(seed_demo(store))
        from chat_relay.web import make_app
        import tornado.ioloop

        relay = ChatRelay(store)
        app = make_app(relay=relay)
        app.listen(args.port, address=args.host)
        print(f"chat-relay listening on http://{args.host}:{args.port} (store={store})", flush=True)
        try:
            tornado.ioloop.IOLoop.current().start()
        except KeyboardInterrupt:
            pass
        finally:
            relay.close()
        return 0

    if args.command == "seed":
        _print_json(seed_demo(store))
        return 0

    relay = ChatRelay(store)
    try:
        if args.command == "publish":
            result = relay.publish(
                args.ticket,
                args.content,
                message_id=args.message_id,
                sender=args.sender,
                type=args.msg_type,
            )
            _print_json({"duplicate": result.duplicate, "message": result.message.to_dict()})
            return 0

        if args.command == "list":
            messages = relay.messages_after(args.ticket, args.after, args.limit)
            _print_json(
                {
                    "ticket_id": args.ticket,
                    "after": args.after,
                    "head_seq": relay.state(args.ticket)["head_seq"],
                    "messages": [message.to_dict() for message in messages],
                }
            )
            return 0

        if args.command == "state":
            _print_json(relay.state(args.ticket))
            return 0

        if args.command == "cursor":
            _print_json(
                {
                    "ticket_id": args.ticket,
                    "subscriber_id": args.sub,
                    "cursor": relay.cursor(args.ticket, args.sub),
                }
            )
            return 0

        if args.command == "ack":
            cursor = relay.ack(args.ticket, args.sub, args.seq, link_id=args.link_id)
            _print_json(
                {"ticket_id": args.ticket, "subscriber_id": args.sub, "cursor": cursor}
            )
            return 0

        if args.command == "import-legacy":
            report = import_legacy_file(
                relay,
                args.file,
                args.ticket,
                default_sender=args.sender,
                default_type=args.msg_type,
                force=args.force,
            )
            _print_json(report.to_dict())
            return 0

        if args.command == "tickets":
            _print_json({"tickets": relay.list_tickets()})
            return 0
    finally:
        relay.close()

    parser.error(f"unknown command: {args.command}")  # pragma: no cover
    return 2


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(main())
