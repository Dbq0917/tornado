"""Durable, cross-process sliding-window rate limiting.

The :class:`SlidingWindowRateLimiter` admits at most *limit* requests per
visitor within every rolling *window* of time. Unlike an in-memory counter,
the whole ledger lives in one shared, durable SQLite file so that:

- several processes or machines sharing the file enforce one limit together,
  instead of each keeping its own counter;
- a restart or a replacement machine keeps the counts that were already
  recorded;
- two concurrent admissions are serialized by a database transaction and can
  never overwrite each other's increment;
- a half-written state file leaves the database unreadable, in which case the
  unrecoverable file is moved aside and treated as never having existed;
- counters written by older versions (a single integer per visitor) are
  migrated on open, with anything unreadable treated as missing (zero).

The limiter is intentionally synchronous: every admission is one short,
indexed transaction. A process-wide :class:`~threading.RLock` additionally
guards in-process callers, while SQLite's locking guards every other process.
"""

from __future__ import annotations

import logging
import os
import sqlite3
import threading
import time
from contextlib import contextmanager
from dataclasses import dataclass
from typing import Optional, Protocol, runtime_checkable

__all__ = [
    "AdmissionResult",
    "Clock",
    "SlidingWindowRateLimiter",
    "SystemClock",
]

logger = logging.getLogger(__name__)

# Bumped whenever the on-disk layout changes. The previous layout kept one
# integer per visitor and could not express individual window events.
SCHEMA_VERSION = 2


@runtime_checkable
class Clock(Protocol):
    """Seam for injecting a deterministic clock in tests."""

    def now(self) -> float:
        """Return the current time, measured in seconds since the epoch."""


class SystemClock:
    """Clock backed by :func:`time.time`."""

    def now(self) -> float:
        return time.time()


@dataclass(frozen=True)
class AdmissionResult:
    """Outcome of a single :meth:`SlidingWindowRateLimiter.admit` call.

    ``allowed`` is whether the request fits the current window. ``count`` is
    the number of events counted for the visitor in the current window after
    the call (including the new event when it was admitted). ``retry_after``
    is the number of seconds until the oldest in-window event expires, or
    ``None`` when there is nothing to wait for.
    """

    allowed: bool
    count: int
    limit: int
    retry_after: Optional[float]


class SlidingWindowRateLimiter:
    """A per-visitor sliding-window limiter backed by one shared file.

    Every limiter constructed with the same ``path`` shares the same counts,
    even across separate processes. The default policy allows 60 requests per
    visitor in any rolling 60-second window.

    Keyword arguments:

    * ``path``: location of the shared SQLite ledger. ``":memory:"`` gives an
      isolated, non-durable limiter that still serializes access.
    * ``limit``: maximum number of events counted within one window.
    * ``window_seconds``: length of the rolling window, in seconds.
    * ``clock``: custom source of the current time.
    * ``legacy_path``: file holding first-generation counters (one integer per
      line as ``visitor count``), imported once when the ledger is new.
    """

    def __init__(
        self,
        path: str,
        limit: int = 60,
        window_seconds: float = 60.0,
        clock: Optional[Clock] = None,
        legacy_path: Optional[str] = None,
    ) -> None:
        if limit <= 0:
            raise ValueError("limit must be positive")
        if window_seconds <= 0:
            raise ValueError("window_seconds must be positive")
        self.path = path
        self.limit = limit
        self.window_seconds = float(window_seconds)
        self.clock: Clock = clock if clock is not None else SystemClock()
        self._legacy_path = legacy_path
        self._lock = threading.RLock()
        self._closed = False
        self._connection = self._open()

    def _connect(self) -> sqlite3.Connection:
        connection = sqlite3.connect(
            self.path,
            timeout=30.0,
            isolation_level=None,
            check_same_thread=False,
        )
        try:
            # Readers never block writers and vice versa, and each
            # transaction is durable before it is reported as committed.
            connection.execute("PRAGMA journal_mode=WAL")
            connection.execute("PRAGMA synchronous=FULL")
            connection.execute("PRAGMA foreign_keys=ON")
        except BaseException:
            connection.close()
            raise
        return connection

    def _open(self) -> sqlite3.Connection:
        connection: Optional[sqlite3.Connection] = None
        try:
            connection = self._connect()
            self._initialize(connection)
            return connection
        except sqlite3.DatabaseError:
            # A crash mid-write or another kind of unreadable file: keep the
            # remnants for inspection but pretend the ledger never existed.
            logger.warning(
                "quota ledger at %s is unreadable; starting fresh", self.path
            )
            if connection is not None:
                connection.close()
                connection = None
            self._quarantine()
            fresh_connection = self._connect()
            try:
                self._initialize(fresh_connection)
            except BaseException:
                fresh_connection.close()
                raise
            return fresh_connection

    def _initialize(self, connection: sqlite3.Connection) -> None:
        # IMMEDIATE takes the write lock up front, so two concurrent openers
        # serialize instead of racing on the schema creation.
        with self._write_transaction(connection):
            connection.execute(
                """
                CREATE TABLE IF NOT EXISTS rate_limit_meta (
                    key TEXT PRIMARY KEY,
                    value TEXT NOT NULL
                )
                """
            )
            connection.execute(
                """
                CREATE TABLE IF NOT EXISTS rate_limit_events (
                    visitor TEXT NOT NULL,
                    ts REAL NOT NULL,
                    request_id TEXT
                )
                """
            )
            # One shared index backs both the per-visitor window lookup and
            # the idempotency check.
            connection.execute(
                """
                CREATE UNIQUE INDEX IF NOT EXISTS
                    rate_limit_events_visitor_request_idx
                    ON rate_limit_events(visitor, request_id)
                WHERE request_id IS NOT NULL
                """
            )
            connection.execute(
                """
                CREATE INDEX IF NOT EXISTS rate_limit_events_visitor_ts_idx
                    ON rate_limit_events(visitor, ts)
                """
            )
            row = connection.execute(
                "SELECT value FROM rate_limit_meta WHERE key = 'schema_version'"
            ).fetchone()
            if row is None:
                self._migrate_legacy(connection)
                connection.execute(
                    "INSERT INTO rate_limit_meta(key, value) "
                    "VALUES('schema_version', ?)",
                    (str(SCHEMA_VERSION),),
                )
            elif int(row[0]) < SCHEMA_VERSION:
                # Older versions wrote at most the plain-integer ledger, which
                # is migrated before the version is ever recorded. Anything
                # newer-looking but older than this build simply keeps working.
                connection.execute(
                    "UPDATE rate_limit_meta SET value = ? WHERE key = 'schema_version'",
                    (str(SCHEMA_VERSION),),
                )

    @staticmethod
    @contextmanager
    def _write_transaction(connection: sqlite3.Connection):
        # IMMEDIATE takes the write lock up front. Concurrent writers block
        # here and re-read the committed state once they hold the lock, so a
        # read-check-write sequence can never lose an update across processes.
        connection.execute("BEGIN IMMEDIATE")
        try:
            yield
        except BaseException:
            connection.rollback()
            raise
        else:
            connection.commit()

    def _migrate_legacy(self, connection: sqlite3.Connection) -> None:
        if not self._legacy_path or not os.path.exists(self._legacy_path):
            return
        now = self.clock.now()
        try:
            with open(self._legacy_path, encoding="utf-8") as legacy_file:
                lines = legacy_file.readlines()
        except OSError:
            logger.warning(
                "legacy quota file %s is unreadable; ignoring",
                self._legacy_path,
            )
            return
        for line in lines:
            parts = line.split()
            if len(parts) < 2:
                # Missing pieces default to zero: nothing is imported.
                continue
            visitor, raw_count = parts[0], parts[1]
            try:
                count = int(raw_count)
            except ValueError:
                # An undecodable legacy record behaves as if never written.
                continue
            if count <= 0:
                continue
            # The old format only knew a total, not when the requests
            # happened. Stamp the inherited events at the migration time so
            # they age out of the sliding window exactly like new ones.
            remaining = min(count, self.limit)
            insert_sql = (
                "INSERT INTO rate_limit_events(visitor, ts, request_id) "
                "VALUES(?, ?, NULL)"
            )
            batch_size = 500
            while remaining > 0:
                size = min(batch_size, remaining)
                connection.executemany(
                    insert_sql, [(visitor, now) for _ in range(size)]
                )
                remaining -= size

    def _quarantine(self) -> None:
        if self.path == ":memory:":
            return
        for suffix in ("", "-wal", "-shm"):
            target = self.path + suffix
            if os.path.exists(target):
                quarantined = (
                    f"{target}.corrupt-{os.getpid()}-"
                    f"{int(time.time() * 1000)}"
                )
                try:
                    os.replace(target, quarantined)
                except OSError:
                    # Last resort: drop the remnants so the fresh ledger can
                    # be created.
                    try:
                        os.remove(target)
                    except OSError:
                        pass

    def admit(
        self, visitor: str, request_id: Optional[str] = None
    ) -> AdmissionResult:
        """Ask whether one request from ``visitor`` may enter.

        When ``request_id`` is given, a repeated admission with the same
        ``(visitor, request_id)`` pair is the same logical request and is
        counted at most once; the original decision is returned again.
        """
        if self._closed:
            raise RuntimeError("rate limiter is closed")
        now = self.clock.now()
        cutoff = now - self.window_seconds
        with self._lock:
            connection = self._connection
            # A unique-index collision means another process committed the
            # same request id first; the next iteration sees it as a
            # duplicate. One collision per id is possible, so a tiny bound
            # guards against an unexpected storm.
            for _ in range(2):
                try:
                    with self._write_transaction(connection):
                        # Expired events can never re-enter the window, so
                        # evict them before every decision to keep the ledger
                        # bounded.
                        connection.execute(
                            "DELETE FROM rate_limit_events WHERE ts <= ?",
                            (cutoff,),
                        )
                        if request_id is not None:
                            duplicate = connection.execute(
                                "SELECT 1 FROM rate_limit_events "
                                "WHERE visitor = ? AND request_id = ? LIMIT 1",
                                (visitor, request_id),
                            ).fetchone()
                            if duplicate is not None:
                                # The first admission already made the
                                # decision; replay it without a new charge.
                                return self._current_result(
                                    connection, visitor, now, allowed=True
                                )
                        row = connection.execute(
                            "SELECT COUNT(*), MIN(ts) FROM rate_limit_events "
                            "WHERE visitor = ?",
                            (visitor,),
                        ).fetchone()
                        current = row[0]
                        oldest = row[1]
                        if current >= self.limit:
                            retry_after = self.window_seconds
                            if oldest is not None:
                                retry_after = max(
                                    0.0, oldest + self.window_seconds - now
                                )
                            return AdmissionResult(
                                allowed=False,
                                count=current,
                                limit=self.limit,
                                retry_after=retry_after,
                            )
                        connection.execute(
                            "INSERT INTO rate_limit_events"
                            "(visitor, ts, request_id) VALUES(?, ?, ?)",
                            (visitor, now, request_id),
                        )
                        return AdmissionResult(
                            allowed=True,
                            count=current + 1,
                            limit=self.limit,
                            retry_after=None,
                        )
                except sqlite3.IntegrityError:
                    if request_id is None:
                        raise
            raise RuntimeError("rate limit admission conflict did not settle")

    def _current_result(
        self,
        connection: sqlite3.Connection,
        visitor: str,
        now: float,
        allowed: bool,
    ) -> AdmissionResult:
        row = connection.execute(
            "SELECT COUNT(*), MIN(ts) FROM rate_limit_events WHERE visitor = ?",
            (visitor,),
        ).fetchone()
        current = row[0]
        oldest = row[1]
        retry_after: Optional[float] = None
        if not allowed and oldest is not None:
            retry_after = max(0.0, oldest + self.window_seconds - now)
        return AdmissionResult(
            allowed=allowed,
            count=current,
            limit=self.limit,
            retry_after=retry_after,
        )

    def count(self, visitor: str) -> int:
        """Return the visitor's events currently inside the rolling window."""
        if self._closed:
            raise RuntimeError("rate limiter is closed")
        now = self.clock.now()
        cutoff = now - self.window_seconds
        with self._lock:
            row = self._connection.execute(
                "SELECT COUNT(*) FROM rate_limit_events WHERE visitor = ? AND ts > ?",
                (visitor, cutoff),
            ).fetchone()
            return int(row[0])

    def reset(self, visitor: Optional[str] = None) -> None:
        """Forget one visitor's events, or every event when omitted."""
        if self._closed:
            raise RuntimeError("rate limiter is closed")
        with self._lock:
            with self._write_transaction(self._connection):
                if visitor is None:
                    self._connection.execute("DELETE FROM rate_limit_events")
                else:
                    self._connection.execute(
                        "DELETE FROM rate_limit_events WHERE visitor = ?",
                        (visitor,),
                    )

    def close(self) -> None:
        """Flush and release the ledger connection."""
        with self._lock:
            if self._closed:
                return
            self._closed = True
            self._connection.close()
