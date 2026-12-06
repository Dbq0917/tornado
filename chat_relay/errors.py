"""Exception types for the reliable customer-service chat relay chain."""

from __future__ import annotations


class ChatRelayError(Exception):
    """Base class for every error raised by :mod:`chat_relay`."""


class TicketNotFound(ChatRelayError):
    """An operation references a ticket (work order) that has no log."""

    def __init__(self, ticket_id: str) -> None:
        self.ticket_id = ticket_id
        super().__init__(f"unknown ticket: {ticket_id!r}")


class LegacyFormatError(ChatRelayError):
    """A legacy line-based storage file cannot be interpreted at all."""


class InvalidMessage(ChatRelayError):
    """A published message is missing required content."""
