"""The reliable chat relay: ordered durable log + resumable subscriptions.

Model of the chain described by the task
----------------------------------------

* A **ticket** (工单) owns one gapless, append-only journal of messages.
  Sequence numbers are assigned under a process/thread + cross-process
  lock at publish time, so concurrent publishers still get a strict
  first-come-first-served order.
* A **subscriber** is a stable chat view (an agent window or a client
  bound to a ticket).  Its durable cursor is the last delivered/acked
  sequence.  The ephemeral **link id** of a transport connection is new
  on every rebuild and is intentionally *not* part of the identity: a
  reconnect with a fresh link id resumes the same ticket/subscriber and
  backfills exactly the missing range.
* :meth:`ChatRelay.connect` returns a :class:`Subscription` whose
  ``backlog`` is everything after the persisted cursor (or an explicit
  ``after_seq``) — this is the "断线几秒发来六条，接回来补齐六条" path.
* Re-opening a :class:`ChatRelay` on the same directory (service restart)
  reloads journals and cursors; publishing continues at ``head + 1`` and
  subscriptions resume at the saved position instead of replaying from
  the start.
"""

from __future__ import annotations

import fcntl
import os
import threading
import uuid
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Iterator

from chat_relay.checkpoint import CursorStore
from chat_relay.journal import TicketJournal, journal_filename, ticket_from_filename
from chat_relay.models import (
    ORIGIN_NEW,
    Message,
    normalize_sender,
    normalize_type,
)

RELAY_LOCK_FILE = "relay.lock"


@dataclass(frozen=True)
class PublishResult:
    """Outcome of :meth:`ChatRelay.publish`."""

    message: Message
    duplicate: bool


class Subscription:
    """A resumable, strictly-ordered view of one ticket for one subscriber."""

    def __init__(
        self,
        relay: "ChatRelay",
        ticket_id: str,
        subscriber_id: str | None,
        link_id: str,
        start_position: int,
    ) -> None:
        self.relay = relay
        self.ticket_id = ticket_id
        self.subscriber_id = subscriber_id
        #: Ephemeral transport-link identity; changes on every rebuild.
        self.link_id = link_id
        #: Resume position chosen at connect (before backlog draining).
        self.start_position = start_position
        #: Last sequence already handed to this view (0 = nothing yet).
        self.position = start_position
        #: Messages backfilled at connect time.
        self.backlog: list[Message] = []
        self._closed = False

    @property
    def cursor(self) -> int:
        """The position this subscription has consumed up to."""
        return self.position

    def fetch_backlog(self) -> list[Message]:
        """Pull the missed range since the start position and advance."""
        self.backlog = self.poll()
        return list(self.backlog)

    def poll(self, limit: int | None = None) -> list[Message]:
        """Return all new messages after ``position`` in strict seq order."""
        if self._closed:
            return []
        messages = self.relay.messages_after(self.ticket_id, self.position, limit)
        if messages:
            self.position = max(self.position, messages[-1].seq)
        return messages

    def wait_for(self, timeout: float = 1.0) -> list[Message]:
        """Wait briefly for newly published messages, then drain them."""
        self.relay.wait_for_new_messages(timeout)
        return self.poll()

    def ack(self, seq: int | None = None) -> int | None:
        """Persist the delivery position for the stable subscriber.

        Anonymous subscriptions (no ``subscriber_id``) keep the position
        in memory only; named subscribers survive restarts.
        """
        target = self.position if seq is None else int(seq)
        if self.subscriber_id is None:
            self.position = max(self.position, target)
            return None
        return self.relay.ack(
            self.ticket_id,
            self.subscriber_id,
            target,
            link_id=self.link_id,
        )

    def close(self) -> None:
        self._closed = True


class ChatRelay:
    """File-backed reliable relay for any number of tickets."""

    def __init__(self, store_dir: Path | str, *, clock: Any = None) -> None:
        self.root = Path(store_dir)
        self.tickets_dir = self.root / "tickets"
        self.tickets_dir.mkdir(parents=True, exist_ok=True)
        self._lock_path = self.root / RELAY_LOCK_FILE
        self._thread_lock = threading.Lock()
        self._condition = threading.Condition()
        self._journals: dict[str, TicketJournal] = {}
        self.cursors = CursorStore(self.root)
        self._clock = clock or _default_clock

    # ------------------------------------------------------------------
    # Locking / journal access
    # ------------------------------------------------------------------

    @contextmanager
    def _transaction(self) -> Iterator[None]:
        """Serialise mutations in-process and across processes via flock."""
        self._thread_lock.acquire()
        fd = os.open(str(self._lock_path), os.O_RDWR | os.O_CREAT, 0o644)
        try:
            fcntl.flock(fd, fcntl.LOCK_EX)
            yield
        finally:
            try:
                fcntl.flock(fd, fcntl.LOCK_UN)
            finally:
                os.close(fd)
                self._thread_lock.release()

    def _journal_path(self, ticket_id: str) -> Path:
        return self.tickets_dir / journal_filename(ticket_id)

    def _journal(self, ticket_id: str) -> TicketJournal:
        journal = self._journals.get(ticket_id)
        if journal is None:
            journal = TicketJournal(self._journal_path(ticket_id))
            self._journals[ticket_id] = journal
        return journal

    def notify_new_messages(self) -> None:
        """Wake subscriptions blocked in :meth:`Subscription.wait_for`."""
        with self._condition:
            self._condition.notify_all()

    def wait_for_new_messages(self, timeout: float) -> None:
        with self._condition:
            self._condition.wait(timeout=max(0.0, timeout))

    # ------------------------------------------------------------------
    # Publishing (ingest)
    # ------------------------------------------------------------------

    def publish(
        self,
        ticket_id: str,
        content: str,
        *,
        message_id: str | None = None,
        sender: str | None = None,
        type: str | None = None,
        ts: float | None = None,
        origin: str = ORIGIN_NEW,
        legacy_seq: int | None = None,
        extra: dict[str, Any] | None = None,
    ) -> PublishResult:
        """Append one message to the ticket log.

        Supplying ``message_id`` makes the call idempotent: a repeat with
        the same id returns the original message with ``duplicate=True``
        and allocates no new sequence and writes nothing.
        """
        if content is None or str(content) == "":
            raise ValueError("message content must not be empty")
        content = str(content)
        with self._transaction():
            journal = self._journal(ticket_id)
            if message_id is not None:
                existing = journal.find_id(str(message_id))
                if existing is not None:
                    return PublishResult(existing, True)
            seq = journal.head_seq + 1
            if message_id is None:
                message_id = f"m-{seq}-{uuid.uuid4().hex[:12]}"
            message = Message(
                seq=seq,
                id=str(message_id),
                ticket_id=str(ticket_id),
                content=content,
                sender=normalize_sender(sender),
                type=normalize_type(type),
                ts=float(self._clock() if ts is None else ts),
                origin=origin,
                legacy_seq=legacy_seq,
                extra=dict(extra or {}),
            )
            journal.append(message)
        self.notify_new_messages()
        return PublishResult(message, False)

    # ------------------------------------------------------------------
    # Reading / catch-up
    # ------------------------------------------------------------------

    def messages_after(
        self, ticket_id: str, after_seq: int = 0, limit: int | None = None
    ) -> list[Message]:
        """Return journal messages with ``seq > after_seq`` in order."""
        with self._transaction():
            journal = self._journal(ticket_id)
            return journal.after(int(after_seq or 0), limit)

    def all_messages(self, ticket_id: str) -> list[Message]:
        with self._transaction():
            return self._journal(ticket_id).messages

    def cursor(self, ticket_id: str, subscriber_id: str) -> int:
        with self._transaction():
            return self.cursors.get(ticket_id, subscriber_id)

    def ack(
        self,
        ticket_id: str,
        subscriber_id: str,
        seq: int,
        *,
        link_id: str | None = None,
    ) -> int:
        """Persist a subscriber's contiguous delivery position."""
        with self._transaction():
            return self.cursors.advance(
                ticket_id, subscriber_id, seq, link_id=link_id
            )

    def connect(
        self,
        ticket_id: str,
        subscriber_id: str | None = None,
        *,
        link_id: str | None = None,
        after_seq: int | None = None,
    ) -> Subscription:
        """Open (or rebuild) a subscription to a ticket.

        A fresh ``link_id`` is generated when none is supplied — this is
        the new transport link created after a signal drop.  The resume
        position is ``after_seq`` when given, otherwise the durable cursor
        of the stable ``subscriber_id`` (0 for an anonymous view).
        The returned subscription already contains the missed backlog.
        """
        new_link_id = link_id or f"link-{uuid.uuid4().hex[:16]}"
        if after_seq is not None:
            start = max(0, int(after_seq))
        elif subscriber_id is not None:
            start = self.cursor(ticket_id, subscriber_id)
        else:
            start = 0
        subscription = Subscription(
            self, ticket_id, subscriber_id, new_link_id, start
        )
        subscription.fetch_backlog()
        return subscription

    # ------------------------------------------------------------------
    # Introspection / lifecycle
    # ------------------------------------------------------------------

    def state(self, ticket_id: str) -> dict[str, Any]:
        with self._transaction():
            journal = self._journal(ticket_id)
            state = journal.state()
            state["ticket_id"] = ticket_id
            state["cursors"] = dict(
                self.cursors.snapshot().get("cursors", {}).get(ticket_id, {})
            )
            return state

    def list_tickets(self) -> list[str]:
        if not self.tickets_dir.exists():
            return []
        return sorted(
            ticket_from_filename(path.name)
            for path in self.tickets_dir.glob("*.log")
            if path.is_file()
        )

    def close(self) -> None:
        """Release in-memory handles (flock fds are per-transaction)."""
        with self._condition:
            self._condition.notify_all()
        self._journals.clear()


def _default_clock() -> float:
    import time

    return time.time()
