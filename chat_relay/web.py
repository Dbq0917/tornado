"""Tornado HTTP + WebSocket front door for the chat relay.

HTTP API (all bodies JSON, ``ensure_ascii=False``):

``GET  /healthz``                              liveness + ticket count
``GET  /``                                     service info
``GET  /api/tickets``                          list tickets with summaries
``GET  /api/tickets/<ticket>/state``           head seq, cursors, corrupt lines
``GET  /api/tickets/<ticket>/messages?after=N&limit=M``
                                               ordered catch-up read
``POST /api/tickets/<ticket>/messages``        publish (idempotent ``message_id``)
``GET  /api/tickets/<ticket>/cursor?sub=S``    durable cursor of a subscriber
``POST /api/tickets/<ticket>/ack``             ``{"sub": S, "seq": N}`` checkpoint
``POST /api/connect``                          ``{ticket, sub?, link_id?, after?}``
                                               opens a resumable view and
                                               returns the backlog
``POST /api/legacy/import``                    ``{path, ticket_id, ...}``

WebSocket ``/ws?ticket=T&sub=S&after=N``:
on connect the server sends ``hello`` (with the freshly minted ephemeral
``link_id`` and resume cursor) followed by every backlogged message as
``{"type":"message","message": {...}}``; it then streams new messages in
order.  Clients send ``{"type":"ack","seq":N}`` to persist the position and
``{"type":"send","content":...}`` to publish.  A reconnect with a *new*
WebSocket connection (new link id) but the same ``ticket`` + ``sub``
resumes exactly where the previous view stopped.
"""

from __future__ import annotations

import json
import os
import uuid
from typing import Any

import tornado.ioloop
import tornado.web
import tornado.websocket

from chat_relay.legacy import import_legacy_file
from chat_relay.relay import ChatRelay

DEFAULT_STORE = os.environ.get("CHAT_RELAY_STORE", "./.chat-relay-store")


def _json_body(handler: tornado.web.RequestHandler) -> dict[str, Any]:
    raw = handler.request.body or b"{}"
    try:
        data = json.loads(raw.decode("utf-8"))
    except (json.JSONDecodeError, UnicodeDecodeError) as exc:
        raise _BadRequest(f"request body must be JSON: {exc}") from exc
    if not isinstance(data, dict):
        raise _BadRequest("request body must be a JSON object")
    return data


class _BadRequest(Exception):
    def __init__(self, message: str, status: int = 400) -> None:
        super().__init__(message)
        self.message = message
        self.status = status


class BaseHandler(tornado.web.RequestHandler):
    relay: ChatRelay

    def initialize(self, relay: ChatRelay) -> None:
        self.relay = relay

    def write_json(self, payload: Any, status: int = 200) -> None:
        self.set_status(status)
        self.set_header("Content-Type", "application/json; charset=utf-8")
        self.write(json.dumps(payload, ensure_ascii=False))

    def write_error_json(self, status: int, message: str) -> None:
        self.write_json({"error": message}, status=status)


class HealthHandler(BaseHandler):
    def get(self) -> None:
        tickets = self.relay.list_tickets()
        self.write_json(
            {
                "ok": True,
                "service": "chat-relay",
                "ticket_count": len(tickets),
                "tickets": tickets,
            }
        )


class IndexHandler(BaseHandler):
    def get(self) -> None:
        self.write_json(
            {
                "service": "chat-relay",
                "endpoints": [
                    "/healthz",
                    "/api/tickets",
                    "/api/tickets/<ticket>/messages",
                    "/api/tickets/<ticket>/ack",
                    "/api/connect",
                    "/ws",
                ],
            }
        )


class TicketsHandler(BaseHandler):
    def get(self) -> None:
        tickets = [self.relay.state(ticket_id) for ticket_id in self.relay.list_tickets()]
        self.write_json({"tickets": tickets})


class TicketStateHandler(BaseHandler):
    def get(self, ticket_id: str) -> None:
        self.write_json(self.relay.state(ticket_id))


class MessagesHandler(BaseHandler):
    def get(self, ticket_id: str) -> None:
        try:
            after = int(self.get_query_argument("after", "0"))
        except ValueError as exc:
            raise _BadRequest("'after' must be an integer") from exc
        limit_raw = self.get_query_argument("limit", None)
        limit = None
        if limit_raw is not None:
            try:
                limit = int(limit_raw)
            except ValueError as exc:
                raise _BadRequest("'limit' must be an integer") from exc
        messages = self.relay.messages_after(ticket_id, after, limit)
        head = self.relay.state(ticket_id)["head_seq"]
        self.write_json(
            {
                "ticket_id": ticket_id,
                "after": max(0, after),
                "head_seq": head,
                "count": len(messages),
                "messages": [message.to_dict() for message in messages],
            }
        )

    def post(self, ticket_id: str) -> None:
        try:
            body = _json_body(self)
            content = body.get("content")
            if content is None or str(content) == "":
                raise _BadRequest("'content' is required")
            result = self.relay.publish(
                ticket_id,
                str(content),
                message_id=(str(body["message_id"]) if body.get("message_id") else None),
                sender=(str(body["sender"]) if body.get("sender") else None),
                type=(str(body["type"]) if body.get("type") else None),
                ts=(float(body["ts"]) if body.get("ts") is not None else None),
            )
        except _BadRequest as exc:
            self.write_error_json(exc.status, exc.message)
            return
        except (TypeError, ValueError) as exc:
            self.write_error_json(400, f"invalid field: {exc}")
            return
        self.write_json(
            {"duplicate": result.duplicate, "message": result.message.to_dict()},
            status=200 if result.duplicate else 201,
        )


class CursorHandler(BaseHandler):
    def get(self, ticket_id: str) -> None:
        subscriber = self.get_query_argument("sub", "")
        if not subscriber:
            self.write_error_json(400, "'sub' query parameter is required")
            return
        self.write_json(
            {
                "ticket_id": ticket_id,
                "subscriber_id": subscriber,
                "cursor": self.relay.cursor(ticket_id, subscriber),
            }
        )

    def post(self, ticket_id: str) -> None:
        try:
            body = _json_body(self)
            subscriber = body.get("sub") or body.get("subscriber_id")
            if not subscriber:
                raise _BadRequest("'sub' is required")
            seq = int(body.get("seq", 0))
            link_id = body.get("link_id")
            cursor = self.relay.ack(
                ticket_id, str(subscriber), seq, link_id=str(link_id) if link_id else None
            )
        except _BadRequest as exc:
            self.write_error_json(exc.status, exc.message)
            return
        except (TypeError, ValueError) as exc:
            self.write_error_json(400, f"invalid field: {exc}")
            return
        self.write_json(
            {"ticket_id": ticket_id, "subscriber_id": str(subscriber), "cursor": cursor}
        )


class ConnectHandler(BaseHandler):
    def post(self) -> None:
        try:
            body = _json_body(self)
            ticket_id = body.get("ticket") or body.get("ticket_id")
            if not ticket_id:
                raise _BadRequest("'ticket' is required")
            subscriber = body.get("sub") or body.get("subscriber_id")
            after_raw = body.get("after") or body.get("after_seq")
            after = int(after_raw) if after_raw is not None else None
            link_id = body.get("link_id")
            subscription = self.relay.connect(
                str(ticket_id),
                str(subscriber) if subscriber else None,
                link_id=str(link_id) if link_id else None,
                after_seq=after,
            )
        except _BadRequest as exc:
            self.write_error_json(exc.status, exc.message)
            return
        except (TypeError, ValueError) as exc:
            self.write_error_json(400, f"invalid field: {exc}")
            return
        self.write_json(
            {
                "ticket_id": subscription.ticket_id,
                "subscriber_id": subscription.subscriber_id,
                "link_id": subscription.link_id,
                "cursor": subscription.start_position,
                "head_seq": subscription.position,
                "backlog_count": len(subscription.backlog),
                "messages": [message.to_dict() for message in subscription.backlog],
            },
            status=201,
        )


class LegacyImportHandler(BaseHandler):
    def post(self) -> None:
        try:
            body = _json_body(self)
            path = body.get("path")
            ticket_id = body.get("ticket") or body.get("ticket_id")
            if not path or not ticket_id:
                raise _BadRequest("'path' and 'ticket' are required")
            report = import_legacy_file(
                self.relay,
                str(path),
                str(ticket_id),
                default_type=str(body.get("type", "text")),
                default_sender=str(body.get("sender", "unknown")),
                force=bool(body.get("force", False)),
            )
        except _BadRequest as exc:
            self.write_error_json(exc.status, exc.message)
            return
        except FileNotFoundError as exc:
            self.write_error_json(404, f"legacy file not found: {exc.filename}")
            return
        except (OSError, ValueError) as exc:
            self.write_error_json(400, f"legacy import failed: {exc}")
            return
        self.write_json(report.to_dict(), status=201)


class ChatWebSocketHandler(tornado.websocket.WebSocketHandler):
    relay: ChatRelay

    def initialize(self, relay: ChatRelay) -> None:
        self.relay = relay
        self._subscription: Any = None
        self._pump_handle: Any = None
        self._pumping = False
        self._io_loop = tornado.ioloop.IOLoop.current()

    def check_origin(self, origin: str) -> bool:
        # Local demo/test tool; allow all origins like a local relay.
        return True

    def open(self) -> None:
        ticket_id = self.get_query_argument("ticket", "").strip()
        if not ticket_id:
            self.close(code=1008, reason="missing ticket")
            return
        subscriber = self.get_query_argument("sub", "").strip() or f"ws-{uuid.uuid4().hex[:12]}"
        after_raw = self.get_query_argument("after", "").strip()
        after = int(after_raw) if after_raw else None
        try:
            self._subscription = self.relay.connect(
                ticket_id, subscriber, after_seq=after
            )
        except (TypeError, ValueError):
            self.close(code=1008, reason="bad after parameter")
            return
        self._pumping = True
        self._send(
            {
                "type": "hello",
                "ticket_id": ticket_id,
                "subscriber_id": subscriber,
                "link_id": self._subscription.link_id,
                "cursor": self._subscription.start_position,
                "head_seq": self._subscription.position,
                "backlog_count": len(self._subscription.backlog),
            }
        )
        for message in self._subscription.backlog:
            self._send({"type": "message", "message": message.to_dict()})
        self._schedule_pump(delay=0.03)

    def on_message(self, raw: str) -> None:
        try:
            data = json.loads(raw)
        except (json.JSONDecodeError, ValueError):
            self._send({"type": "error", "error": "invalid JSON"})
            return
        if not isinstance(data, dict):
            self._send({"type": "error", "error": "expected JSON object"})
            return
        kind = data.get("type")
        if kind == "ping":
            self._send({"type": "pong"})
        elif kind == "ack":
            try:
                seq = int(data.get("seq", self._subscription.position))
                cursor = self._subscription.ack(seq)
            except (TypeError, ValueError, AttributeError) as exc:
                self._send({"type": "error", "error": str(exc)})
                return
            self._send({"type": "acked", "cursor": cursor if cursor is not None else seq})
        elif kind == "send":
            content = data.get("content")
            if content is None or str(content) == "":
                self._send({"type": "error", "error": "'content' is required"})
                return
            result = self.relay.publish(
                self._subscription.ticket_id,
                str(content),
                message_id=(str(data["message_id"]) if data.get("message_id") else None),
                sender=(str(data["sender"]) if data.get("sender") else None),
                type=(str(data["type"]) if data.get("type") else None),
            )
            self._send(
                {
                    "type": "published",
                    "duplicate": result.duplicate,
                    "message": result.message.to_dict(),
                }
            )
            self._pump()
        else:
            self._send({"type": "error", "error": f"unknown message type: {kind!r}"})

    def on_close(self) -> None:
        self._pumping = False
        if self._pump_handle is not None:
            self._io_loop.remove_timeout(self._pump_handle)
            self._pump_handle = None
        if self._subscription is not None:
            self._subscription.close()

    def _schedule_pump(self, delay: float = 0.05) -> None:
        if self._pumping and self._pump_handle is None:
            self._pump_handle = self._io_loop.call_later(delay, self._pump)

    def _pump(self) -> None:
        self._pump_handle = None
        if not self._pumping or self._subscription is None:
            return
        try:
            messages = self._subscription.poll()
            for message in messages:
                self._send({"type": "message", "message": message.to_dict()})
        except tornado.websocket.WebSocketClosedError:
            self._pumping = False
            return
        except Exception:  # pragma: no cover - defensive: keep the loop alive
            tornado.log.app_log.exception("chat relay ws pump failed")
        self._schedule_pump()

    def _send(self, payload: dict[str, Any]) -> bool:
        try:
            self.write_message(json.dumps(payload, ensure_ascii=False))
            return True
        except tornado.websocket.WebSocketClosedError:
            self._pumping = False
            return False


def make_app(
    relay: ChatRelay | None = None,
    *,
    store_dir: str | os.PathLike[str] | None = None,
) -> tornado.web.Application:
    """Build the Tornado application; create a relay when not supplied."""
    if relay is None:
        relay = ChatRelay(store_dir or DEFAULT_STORE)
    settings = {"relay": relay}
    routes = [
        (r"/healthz", HealthHandler, settings),
        (r"/", IndexHandler, settings),
        (r"/api/tickets", TicketsHandler, settings),
        (r"/api/tickets/([^/]+)/state", TicketStateHandler, settings),
        (r"/api/tickets/([^/]+)/messages", MessagesHandler, settings),
        (r"/api/tickets/([^/]+)/cursor", CursorHandler, settings),
        (r"/api/tickets/([^/]+)/ack", CursorHandler, settings),
        (r"/api/connect", ConnectHandler, settings),
        (r"/api/legacy/import", LegacyImportHandler, settings),
        (r"/ws", ChatWebSocketHandler, settings),
    ]
    return tornado.web.Application(routes, compress_response=False)
