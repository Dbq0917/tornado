"""Tornado HTTP front end for the soft-delete store.

Endpoints
---------

* ``GET  /``                 - service index with the endpoint list
* ``GET  /healthz``          - liveness + counts (``{"ok": true, ...}``)
* ``GET  /api/state``        - store status / migration report
* ``GET  /api/items``        - active list (deleted records excluded)
* ``POST /api/items``        - create ``{"title": ..., ...}``
* ``GET  /api/items/<id>``   - active detail; 404 for missing *and* deleted
* ``DELETE /api/items/<id>`` - soft delete (idempotent)
* ``POST /api/items/<id>/restore`` - restore one id (idempotent)
* ``POST /api/restore``      - body ``{"id": "<id>"}`` alias
* ``GET  /api/trash``        - deleted records available for undo

The list handler and the detail handler call the same
:class:`~soft_delete.store.ItemStore` read methods, so they can never
reach different conclusions about the same record.
"""

from __future__ import annotations

import json
from typing import Any

import tornado.web

from soft_delete.errors import ItemExists, ItemNotFound
from soft_delete.store import ItemStore

ENDPOINT_INDEX: dict[str, Any] = {
    "service": "soft-delete",
    "ok": True,
    "description": "Soft-delete with recoverable trash, durable storage and idempotent restore.",
    "endpoints": [
        {"method": "GET", "path": "/healthz", "purpose": "health and counts"},
        {"method": "GET", "path": "/api/state", "purpose": "store status and legacy migration"},
        {"method": "GET", "path": "/api/items", "purpose": "active list"},
        {"method": "POST", "path": "/api/items", "purpose": "create a record"},
        {"method": "GET", "path": "/api/items/<id>", "purpose": "active detail (404 when deleted)"},
        {"method": "DELETE", "path": "/api/items/<id>", "purpose": "soft delete (idempotent)"},
        {
            "method": "POST",
            "path": "/api/items/<id>/restore",
            "purpose": "restore one record (idempotent)",
        },
        {"method": "POST", "path": "/api/restore", "purpose": 'restore alias with {"id": ...}'},
        {"method": "GET", "path": "/api/trash", "purpose": "deleted records for undo"},
    ],
}


class BaseHandler(tornado.web.RequestHandler):
    @property
    def store(self) -> ItemStore:
        return self.application.settings["store"]  # type: ignore[no-any-return]

    def write_json(self, payload: Any, status: int = 200) -> None:
        self.set_status(status)
        self.set_header("Content-Type", "application/json; charset=utf-8")
        self.write(json.dumps(payload, ensure_ascii=False))

    def read_json_body(self) -> dict[str, Any] | None:
        if not self.request.body:
            return {}
        try:
            payload = json.loads(self.request.body.decode("utf-8"))
        except (json.JSONDecodeError, UnicodeDecodeError):
            self.write_json({"ok": False, "error": "invalid_json_body"}, status=400)
            return None
        if not isinstance(payload, dict):
            self.write_json({"ok": False, "error": "body_must_be_json_object"}, status=400)
            return None
        return payload

    def write_error(self, status_code: int, **kwargs: Any) -> None:
        # Every error from this service is a stable JSON envelope.
        self.write_json(
            {"ok": False, "error": "http_error", "status": status_code},
            status=status_code,
        )


class IndexHandler(BaseHandler):
    def get(self) -> None:
        self.write_json(ENDPOINT_INDEX)


class HealthHandler(BaseHandler):
    def get(self) -> None:
        status = self.store.status()
        self.write_json(status)


class StateHandler(BaseHandler):
    def get(self) -> None:
        self.write_json(self.store.status())


class ItemsHandler(BaseHandler):
    def get(self) -> None:
        items = self.store.list_items()
        self.write_json({"ok": True, "items": items, "count": len(items)})

    def post(self) -> None:
        body = self.read_json_body()
        if body is None:
            return
        client_id = body.pop("id", None) or body.pop("item_id", None)
        try:
            item = self.store.create_item(body, item_id=str(client_id) if client_id else None)
        except ItemExists:
            self.write_json({"ok": False, "error": "already_exists", "id": client_id}, status=409)
            return
        self.write_json({"ok": True, "item": item}, status=201)


class ItemHandler(BaseHandler):
    def get(self, item_id: str) -> None:
        try:
            item = self.store.get_item(item_id)
        except ItemNotFound:
            self.write_json({"ok": False, "error": "not_found", "id": item_id}, status=404)
            return
        self.write_json({"ok": True, "item": item})

    def delete(self, item_id: str) -> None:
        try:
            result = self.store.delete_item(item_id, by=self._operator())
        except ItemNotFound:
            self.write_json({"ok": False, "error": "not_found", "id": item_id}, status=404)
            return
        self.write_json(
            {
                "ok": True,
                "id": result.id,
                "changed": result.changed,
                "deleted": True,
                "item": result.record,
            }
        )

    def _operator(self) -> str | None:
        return self.request.headers.get("X-Operator") or None


class ItemRestoreHandler(BaseHandler):
    def post(self, item_id: str) -> None:
        body = self.read_json_body()
        if body is None:
            return
        operator = body.pop("by", None) or self.request.headers.get("X-Operator")
        try:
            result = self.store.restore_item(item_id, by=operator)
        except ItemNotFound:
            self.write_json({"ok": False, "error": "not_found", "id": item_id}, status=404)
            return
        self.write_json(
            {
                "ok": True,
                "id": result.id,
                "restored": result.changed,
                "item": result.record,
            }
        )


class RestoreAliasHandler(BaseHandler):
    def post(self) -> None:
        body = self.read_json_body()
        if body is None:
            return
        item_id = body.get("id") or body.get("item_id")
        if not item_id:
            self.write_json({"ok": False, "error": "missing_id"}, status=400)
            return
        operator = body.get("by") or self.request.headers.get("X-Operator")
        try:
            result = self.store.restore_item(str(item_id), by=operator)
        except ItemNotFound:
            self.write_json({"ok": False, "error": "not_found", "id": str(item_id)}, status=404)
            return
        self.write_json(
            {
                "ok": True,
                "id": result.id,
                "restored": result.changed,
                "item": result.record,
            }
        )


class TrashHandler(BaseHandler):
    def get(self) -> None:
        items = self.store.list_trash()
        self.write_json({"ok": True, "items": items, "count": len(items)})


class NotFoundHandler(BaseHandler):
    def get(self, path: str) -> None:
        self.write_json({"ok": False, "error": "not_found", "path": path}, status=404)

    post = get
    delete = get
    put = get
    patch = get


def make_app(store: ItemStore) -> tornado.web.Application:
    """Build the Tornado application bound to ``store``."""
    routes = [
        (r"/", IndexHandler),
        (r"/healthz$", HealthHandler),
        (r"/api/state$", StateHandler),
        (r"/api/items$", ItemsHandler),
        (r"/api/items/([^/]+)/restore$", ItemRestoreHandler),
        (r"/api/items/([^/]+)$", ItemHandler),
        (r"/api/restore$", RestoreAliasHandler),
        (r"/api/trash$", TrashHandler),
        (r"/(.*)$", NotFoundHandler),
    ]
    return tornado.web.Application(
        routes,
        store=store,
        debug=False,
        autoreload=False,
        compress_response=False,
        xsrf_cookies=False,
    )


def serve_forever(store: ItemStore, host: str = "127.0.0.1", port: int = 8123) -> None:
    """Start the HTTP server and block on the Tornado IOLoop."""
    import signal

    from tornado.httpserver import HTTPServer
    from tornado.ioloop import IOLoop

    app = make_app(store)
    server = HTTPServer(app)
    server.listen(port, address=host)
    loop = IOLoop.current()

    asyncio_loop = getattr(loop, "asyncio_loop", None)

    def _request_stop() -> None:
        # Runs on the loop thread (asyncio signal callback) or via the
        # classic handler bridge; stopping is idempotent.
        loop.stop()

    if asyncio_loop is not None and hasattr(asyncio_loop, "add_signal_handler"):
        for signum in (signal.SIGTERM, signal.SIGINT):
            try:
                asyncio_loop.add_signal_handler(signum, _request_stop)
            except (NotImplementedError, RuntimeError):
                # e.g. non-main thread or a platform without wakeup fd.
                signal.signal(signum, lambda *_args: loop.add_callback(loop.stop))
    else:

        def _classic_stop(_signum: int, _frame: Any) -> None:
            loop.add_callback(loop.stop)

        signal.signal(signal.SIGTERM, _classic_stop)
        signal.signal(signal.SIGINT, _classic_stop)
    loop.start()
