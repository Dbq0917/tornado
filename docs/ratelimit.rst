``tornado.ratelimit`` -- Durable sliding-window rate limiting
=============================================================

.. versionadded:: 6.7

Limit how often a visitor may pass through an entry point with a sliding
window: at most *limit* requests are admitted within every rolling *window*
of time (by default 60 requests per 60 seconds). The ledger is stored in one
shared SQLite file, so every process or machine that opens the same file
enforces a single limit instead of keeping its own counter.

The counts are durable, so restarting a process or replacing a machine does
not reset them; each admission is one serialized transaction, so concurrent
callers can never overwrite each other's increments. Files written by the
first-generation format (one integer per visitor) are migrated on open, and
an unreadable ledger is moved aside and treated as empty instead of wedging
the process.

.. automodule:: tornado.ratelimit

   SlidingWindowRateLimiter
   ------------------------
   .. autoclass:: SlidingWindowRateLimiter
      :members:

   AdmissionResult
   ---------------
   .. autoclass:: AdmissionResult
      :members:

   Clock
   -----
   .. autoclass:: Clock
      :members:

   SystemClock
   -----------
   .. autoclass:: SystemClock
      :members:
