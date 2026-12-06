"""Durable delivery cursors (checkpoints) per ticket + subscriber window.

A subscriber is a *stable* chat view (an agent window, a connected client
session bound to a work order).  The ephemeral transport link id is kept
only for diagnostics and never participates in the cursor key, so a link
rebuild with a brand-new connection id resumes the exact same position.

The cursor file is replaced atomically (temp + fsync + rename); a crash
never leaves a half-written checkpoint.  Advancing is monotonic, so a
late/duplicate ack can never move the position backwards.
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

from chat_relay.util import atomic_write_json, utc_now_iso

CURSORS_FILE = "cursors.json"
CURSORS_VERSION = 1


class CursorStore:
    """Maps ``ticket_id -> subscriber_id -> {seq, updated_at, link_id}``."""

    def __init__(self, store_dir: Path | str) -> None:
        self.root = Path(store_dir)
        self.path = self.root / CURSORS_FILE
        self._data: dict[str, Any] = {"version": CURSORS_VERSION, "cursors": {}}
        self._load()

    def _load(self) -> None:
        if not self.path.exists():
            return
        try:
            raw = json.loads(self.path.read_text(encoding="utf-8"))
        except (json.JSONDecodeError, OSError, UnicodeDecodeError):
            # Atomic replacement should prevent this; if the file was hand
            # damaged, start from an empty position rather than crashing the
            # whole service.  The append-only journal still allows full
            # re-catch-up.
            self._data = {"version": CURSORS_VERSION, "cursors": {}}
            return
        cursors = raw.get("cursors") if isinstance(raw, dict) else None
        if isinstance(cursors, dict):
            self._data["cursors"] = cursors

    def get(self, ticket_id: str, subscriber_id: str) -> int:
        ticket_cursors = self._data["cursors"].get(ticket_id)
        if not isinstance(ticket_cursors, dict):
            return 0
        entry = ticket_cursors.get(subscriber_id)
        if isinstance(entry, dict):
            try:
                return max(0, int(entry.get("seq") or 0))
            except (TypeError, ValueError):
                return 0
        try:
            return max(0, int(entry or 0))
        except (TypeError, ValueError):
            return 0

    def snapshot(self) -> dict[str, Any]:
        return json.loads(json.dumps(self._data, ensure_ascii=False))

    def advance(
        self,
        ticket_id: str,
        subscriber_id: str,
        seq: int,
        *,
        link_id: str | None = None,
    ) -> int:
        """Persist ``seq`` as the delivery position; never moves backwards."""
        seq = max(0, int(seq))
        ticket_cursors = self._data["cursors"].setdefault(ticket_id, {})
        current = self.get(ticket_id, subscriber_id)
        new_seq = max(current, seq)
        entry: dict[str, Any] = {
            "seq": new_seq,
            "updated_at": utc_now_iso(),
        }
        if link_id is not None:
            entry["link_id"] = link_id
        ticket_cursors[subscriber_id] = entry
        atomic_write_json(self.path, self._data)
        return new_seq
