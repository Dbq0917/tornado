"""chat_relay — a durable, ordered, deduplicating chat relay for support tickets.

The package repairs the whole delivery chain described by the task story:

* **断线补漏** — :meth:`ChatRelay.connect` replays every message after the
  subscriber's durable cursor, so the six messages sent during a garage
  signal gap come back in full on reconnect.
* **重样一次** — publishes with a stable ``message_id`` are idempotent and
  :class:`chat_relay.inbox.OrderedInbox` / :func:`dedupe_messages` collapse
  overlapping redeliveries by id and seq.
* **先到先发** — per-ticket gapless monotonic sequences are assigned under
  a lock; subscriptions and inboxes emit strictly in seq order with no
  out-of-order jump.
* **重启续传** — journals are fsynced JSON lines and cursors are atomically
  replaced ``cursors.json``; a new :class:`ChatRelay` on the same directory
  resumes at the saved position.
* **旧格式认账** — :mod:`chat_relay.legacy` decodes UTF-8/GBK/UTF-16 old
  line ``seq + content`` files, understands several separators and fills
  defaults for missing fields (missing type -> ``text``).
* **坏行隔离** — the line-oriented journal skips and reports corrupt or
  half-written records; only the bad line is discarded and later records
  stay readable (a torn tail is truncated exactly).

The HTTP/WebSocket front door lives in :mod:`chat_relay.web` and the
command line in :mod:`chat_relay.cli`.  The core only depends on the
Python standard library; the web layer uses the Tornado shipped in this
repository.
"""

from __future__ import annotations

from chat_relay.checkpoint import CursorStore
from chat_relay.inbox import OrderedInbox, dedupe_messages
from chat_relay.journal import CorruptLine, TicketJournal, read_snapshot
from chat_relay.legacy import (
    ImportReport,
    LegacyFileResult,
    LegacyRecord,
    import_legacy_file,
    read_legacy_file,
)
from chat_relay.models import Message, MessageType
from chat_relay.relay import ChatRelay, PublishResult, Subscription

__version__ = "1.0.0"

__all__ = [
    "ChatRelay",
    "CursorStore",
    "CorruptLine",
    "ImportReport",
    "LegacyFileResult",
    "LegacyRecord",
    "Message",
    "MessageType",
    "OrderedInbox",
    "PublishResult",
    "Subscription",
    "TicketJournal",
    "dedupe_messages",
    "import_legacy_file",
    "read_legacy_file",
    "read_snapshot",
]
