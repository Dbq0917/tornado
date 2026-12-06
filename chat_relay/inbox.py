"""Client/render-side buffers that make delivery exactly-once and ordered."""

from __future__ import annotations

from typing import Iterable

from chat_relay.models import Message


def dedupe_messages(messages: Iterable[Message]) -> list[Message]:
    """Drop repeated deliveries, keeping the first occurrence in order.

    Dedup keys are the stable message ``id`` (preferred) and the per-ticket
    ``seq``.  This covers at-least-once redelivery after a reconnect where
    the server replays an overlapping range.
    """
    seen_ids: set[str] = set()
    seen_seqs: set[int] = set()
    result: list[Message] = []
    for message in messages:
        if message.id in seen_ids or message.seq in seen_seqs:
            continue
        seen_ids.add(message.id)
        seen_seqs.add(message.seq)
        result.append(message)
    return result


class OrderedInbox:
    """A window-side inbox that renders only a contiguous FIFO prefix.

    * Duplicate messages (same id or seq) are discarded — "重样的只出现
      一次".
    * Messages are buffered by seq and released strictly in ascending
      order; a later message can never jump ahead of an earlier missing
      one — "按先后走，先到先发不许插队".

    Construct with ``after_seq`` equal to the last seq already rendered so
    the first expected position is ``after_seq + 1``.
    """

    def __init__(self, after_seq: int = 0) -> None:
        self._expected = int(after_seq) + 1
        self._seen_ids: set[str] = set()
        self._seen_seqs: set[int] = set()
        self._pending: dict[int, Message] = {}
        self.delivered: list[Message] = []

    @property
    def next_seq(self) -> int:
        return self._expected

    @property
    def pending_count(self) -> int:
        return len(self._pending)

    def add(self, message: Message) -> list[Message]:
        """Accept one delivered message; return newly renderable messages."""
        if message.id in self._seen_ids or message.seq in self._seen_seqs:
            return []
        self._seen_ids.add(message.id)
        self._seen_seqs.add(message.seq)
        if message.seq < self._expected:
            # Overlapping replay of something already rendered.
            return []
        self._pending[message.seq] = message
        return self._release_ready()

    def _release_ready(self) -> list[Message]:
        released: list[Message] = []
        while self._expected in self._pending:
            ready = self._pending.pop(self._expected)
            self._expected += 1
            self.delivered.append(ready)
            released.append(ready)
        return released

    def add_many(self, messages: Iterable[Message]) -> list[Message]:
        released: list[Message] = []
        for message in messages:
            released.extend(self.add(message))
        return released

    def flush(self) -> list[Message]:
        """Release whatever contiguous prefix is currently buffered."""
        return self._release_ready()
