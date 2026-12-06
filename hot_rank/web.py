"""Tornado HTTP front door for the hot ranking board.

Endpoints:

* ``GET /rank`` (and ``/api/rank``) -- the ranking mouth, always top ten;
  consecutive calls alternate tied entries.
* ``GET /`` -- a small server-rendered board page.
* ``GET /healthz`` -- liveness probe used by process tests.
* ``POST /track`` (alias ``/report``) -- count a link; with ``node`` the hit
  lands in that machine's durable shard, otherwise straight into the cache.
* ``POST /batch`` -- stage one or more daily change batches (dedup by id).
* ``POST /merge`` -- run the locked multi-source merge once.
* ``POST /import-legacy`` -- import legacy ``link number`` text/JSON.
"""

from __future__ import annotations

import json
import logging
from typing import Any

import tornado.escape
import tornado.web

from hot_rank.errors import HotRankError, InvalidBatchError
from hot_rank.models import Batch
from hot_rank.store import TOP_LIMIT_DEFAULT, HotRankStore

logger = logging.getLogger("hot_rank.web")


class HotRankHandler(tornado.web.RequestHandler):
    """Base handler carrying the shared :class:`HotRankStore`."""

    def initialize(self, store: HotRankStore) -> None:
        self.store = store

    def write_json(self, payload: dict[str, Any], status: int = 200) -> None:
        self.set_status(status)
        self.set_header("Content-Type", "application/json; charset=utf-8")
        self.write(json.dumps(payload, ensure_ascii=False))

    def read_json_body(self) -> dict[str, Any]:
        raw = self.request.body or b""
        if not raw.strip():
            return {}
        try:
            payload = json.loads(raw.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise HotRankError(f"request body is not valid JSON: {exc}") from exc
        if not isinstance(payload, dict):
            raise HotRankError("request body must be a JSON object")
        return payload

    def limit_argument(self) -> int:
        raw = self.get_query_argument("limit", None)
        if raw is None or raw == "":
            return TOP_LIMIT_DEFAULT
        try:
            limit = int(raw)
        except (TypeError, ValueError) as exc:
            raise HotRankError("'limit' must be an integer") from exc
        if limit < 1:
            raise HotRankError("'limit' must be positive")
        # The product board is the top ten; never expose more than ten.
        return min(limit, TOP_LIMIT_DEFAULT)


class HealthHandler(HotRankHandler):
    def get(self) -> None:
        self.write_json({"ok": True, "service": "hot_rank", **self.store.stats()})


class RankHandler(HotRankHandler):
    def get(self) -> None:
        try:
            limit = self.limit_argument()
        except HotRankError as exc:
            self.write_json({"ok": False, "error": str(exc)}, status=400)
            return
        self.write_json(self.store.rank_payload(limit=limit))


class IndexHandler(HotRankHandler):
    def get(self) -> None:
        rows = self.store.rankings(limit=TOP_LIMIT_DEFAULT)
        body_rows = "\n".join(
            "<tr><td class='rank'>{rank}</td>"
            "<td class='link'><a href='{link}'>{link}</a></td>"
            "<td class='count'>{count}</td></tr>".format(
                rank=row.rank,
                link=tornado.escape.xhtml_escape(row.link),
                count=row.count,
            )
            for row in rows
        )
        if not body_rows:
            body_rows = (
                "<tr><td colspan='3' class='empty'>榜单还空着，"
                "先上报几条链接吧。</td></tr>"
            )
        html = _INDEX_HTML.replace("__ROWS__", body_rows).replace(
            "__GENERATED__", tornado.escape.xhtml_escape(self.store.stats()["cache_path"])
        )
        self.set_header("Content-Type", "text/html; charset=utf-8")
        self.write(html)


class TrackHandler(HotRankHandler):
    def post(self) -> None:
        try:
            payload = self.read_json_body()
            events = payload.get("items")
            if events is None:
                events = [payload]
            if not isinstance(events, list) or not events:
                raise HotRankError("expected 'link' or non-empty 'items'")
            results = []
            for event in events:
                if not isinstance(event, dict):
                    raise HotRankError("each track event must be an object")
                link = event.get("link") or event.get("url")
                if not isinstance(link, str) or not link.strip():
                    raise HotRankError("each event requires a non-empty 'link'")
                amount = event.get("count", event.get("amount", event.get("n", 1)))
                if isinstance(amount, bool) or not isinstance(amount, int) or amount < 0:
                    raise HotRankError("'count' must be a non-negative integer")
                node = event.get("node") or event.get("machine")
                if node:
                    node_total = self.store.record(link.strip(), amount, node=str(node))
                    results.append(
                        {
                            "ok": True,
                            "mode": "node_shard",
                            "node": str(node),
                            "link": link.strip(),
                            "node_total": node_total,
                        }
                    )
                else:
                    total = self.store.add(link.strip(), amount)
                    results.append(
                        {
                            "ok": True,
                            "mode": "cache",
                            "link": link.strip(),
                            "count": total,
                        }
                    )
            self.write_json({"ok": True, "results": results, "accepted": len(results)})
        except (HotRankError, ValueError) as exc:
            self.write_json({"ok": False, "error": str(exc)}, status=400)


class BatchHandler(HotRankHandler):
    def post(self) -> None:
        try:
            payload = self.read_json_body()
            raw_batches = payload.get("batches")
            if raw_batches is None:
                raw_batches = [payload.get("batch", payload)]
            if not isinstance(raw_batches, list) or not raw_batches:
                raise HotRankError("expected a batch object or non-empty 'batches'")
            submissions = []
            for raw_batch in raw_batches:
                if isinstance(raw_batch, dict) and "batch" in raw_batch and isinstance(
                    raw_batch["batch"], dict
                ):
                    raw_batch = raw_batch["batch"]
                batch = Batch.from_dict(raw_batch)
                result = self.store.submit_batch(batch)
                submissions.append(result.to_dict())
            should_merge = bool(payload.get("merge")) or self.get_query_argument(
                "merge", None
            ) in ("1", "true", "yes")
            merge_report = self.store.merge().to_dict() if should_merge else None
            self.write_json(
                {"ok": True, "submitted": submissions, "merge": merge_report}
            )
        except (HotRankError, InvalidBatchError, ValueError) as exc:
            self.write_json({"ok": False, "error": str(exc)}, status=400)


class MergeHandler(HotRankHandler):
    def post(self) -> None:
        report = self.store.merge()
        self.write_json({"ok": True, "merge": report.to_dict()})


class LegacyImportHandler(HotRankHandler):
    def post(self) -> None:
        try:
            content_type = self.request.headers.get("Content-Type", "")
            source_id = self.get_query_argument("source_id", None)
            if "application/json" in content_type:
                payload = self.read_json_body()
                text = payload.get("text")
                if not isinstance(text, str):
                    raise HotRankError("JSON body requires a 'text' string")
                source_id = payload.get("source_id") or source_id
            else:
                text = self.request.body.decode("utf-8", errors="replace")
            parsed, report = self.store.import_legacy_text(text, source_id=source_id)
            self.write_json(
                {
                    "ok": True,
                    "source_id": source_id or "legacy-text",
                    "record_count": len(parsed.records),
                    "error_count": len(parsed.errors),
                    "errors": [error.to_dict() for error in parsed.errors],
                    "merge": report.to_dict(),
                }
            )
        except (HotRankError, ValueError) as exc:
            self.write_json({"ok": False, "error": str(exc)}, status=400)


def make_app(
    store: HotRankStore | None = None,
    *,
    directory: str | None = None,
    **application_kwargs: Any,
) -> tornado.web.Application:
    """Build the Tornado application, sharing one store across handlers."""
    if store is None:
        if directory is None:
            raise ValueError("make_app requires a store or a directory")
        store = HotRankStore(directory)
    routes = [
        (r"/", IndexHandler, {"store": store}),
        (r"/rank", RankHandler, {"store": store}),
        (r"/api/rank", RankHandler, {"store": store}),
        (r"/healthz", HealthHandler, {"store": store}),
        (r"/track", TrackHandler, {"store": store}),
        (r"/report", TrackHandler, {"store": store}),
        (r"/batch", BatchHandler, {"store": store}),
        (r"/merge", MergeHandler, {"store": store}),
        (r"/import-legacy", LegacyImportHandler, {"store": store}),
    ]
    application_kwargs.setdefault("autoreload", False)
    return tornado.web.Application(routes, **application_kwargs)


_INDEX_HTML = """<!DOCTYPE html>
<html lang="zh-CN">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>热门榜 Top 10</title>
<style>
  body { font-family: -apple-system, "PingFang SC", "Microsoft YaHei", sans-serif;
         background: #f6f7fb; margin: 0; padding: 32px 16px; color: #1f2430; }
  .board { max-width: 860px; margin: 0 auto; background: #fff; border-radius: 14px;
           box-shadow: 0 8px 30px rgba(31,36,48,.08); overflow: hidden; }
  header { padding: 22px 28px; background: linear-gradient(135deg,#ff5f6d,#ffc371); color: #fff; }
  header h1 { margin: 0; font-size: 22px; }
  header p { margin: 6px 0 0; font-size: 13px; opacity: .92; }
  table { width: 100%; border-collapse: collapse; }
  th, td { padding: 12px 28px; text-align: left; border-bottom: 1px solid #f0f1f5; font-size: 14px; }
  th { background: #fafbfe; color: #6b7280; font-weight: 600; font-size: 12px; }
  td.rank { width: 64px; font-weight: 700; color: #ff5f6d; }
  td.count { width: 110px; text-align: right; font-variant-numeric: tabular-nums; font-weight: 600; }
  td.link a { color: #2b6cb0; text-decoration: none; word-break: break-all; }
  td.link a:hover { text-decoration: underline; }
  .empty { text-align: center; color: #9aa0ad; padding: 36px; }
  footer { padding: 14px 28px; font-size: 12px; color: #9aa0ad; }
</style>
</head>
<body>
  <main class="board">
    <header>
      <h1>热门链接榜 · Top 10</h1>
      <p>多机计数合并入一份缓存；并列条目每次展示自动互换前后。缓存：__GENERATED__</p>
    </header>
    <table>
      <thead><tr><th>#</th><th>链接</th><th style="text-align:right">热度</th></tr></thead>
      <tbody>
__ROWS__
      </tbody>
    </table>
    <footer>数据来自 <code>GET /rank</code>；每 5 秒自动刷新。</footer>
  </main>
  <script>
    async function refresh() {
      try {
        const resp = await fetch('/rank', {headers: {'Accept': 'application/json'}});
        const data = await resp.json();
        const tbody = document.querySelector('tbody');
        if (!data.ranks || !data.ranks.length) return;
        tbody.innerHTML = data.ranks.map(r => (
          '<tr><td class="rank">' + r.rank + '</td>' +
          '<td class="link"><a href="' + encodeURI(r.link).replace(/%3A/g, ':').replace(/%2F/g, '/') + '">' +
            r.link.replace(/[&<>"]/g, c => ({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;'}[c])) +
          '</a></td><td class="count">' + r.count + '</td></tr>'
        )).join('');
      } catch (err) { /* keep the last rendered board */ }
    }
    setInterval(refresh, 5000);
  </script>
</body>
</html>
"""
