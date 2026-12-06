"""Small filesystem helpers: atomic JSON writes and process-safe locks."""

from __future__ import annotations

import fcntl
import hashlib
import json
import os
import threading
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Iterator

_THREAD_LOCKS_GUARD = threading.Lock()
_THREAD_LOCKS: dict[str, threading.RLock] = {}


def utc_now_iso() -> str:
    """Return a timezone-aware UTC timestamp in compact ISO-8601 form."""
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def thread_lock_for(path: str | os.PathLike[str]) -> threading.RLock:
    """Return a process-local reentrant lock shared by all threads for ``path``."""
    key = os.path.realpath(os.fspath(path))
    with _THREAD_LOCKS_GUARD:
        lock = _THREAD_LOCKS.get(key)
        if lock is None:
            lock = threading.RLock()
            _THREAD_LOCKS[key] = lock
        return lock


@contextmanager
def file_lock(lock_path: str | os.PathLike[str]) -> Iterator[None]:
    """Serialise critical sections across threads and processes.

    A per-path ``threading.RLock`` handles threads inside one process and
    ``fcntl.flock`` on a dedicated ``*.lock`` file handles separate
    processes.  The lock file itself is never the JSON data file being
    replaced, so atomic ``os.replace`` writes do not invalidate the lock.
    """
    path = Path(lock_path)
    path.parent.mkdir(parents=True, exist_ok=True)
    rlock = thread_lock_for(path)
    rlock.acquire()
    fd = os.open(path, os.O_RDWR | os.O_CREAT, 0o644)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX)
        yield
    finally:
        try:
            fcntl.flock(fd, fcntl.LOCK_UN)
        finally:
            os.close(fd)
            rlock.release()


def fsync_directory(directory: str | os.PathLike[str]) -> None:
    """Best-effort fsync of a directory so a rename is durable."""
    try:
        fd = os.open(directory, os.O_RDONLY)
    except OSError:
        return
    try:
        os.fsync(fd)
    except OSError:
        pass
    finally:
        os.close(fd)


def atomic_write_bytes(path: str | os.PathLike[str], data: bytes) -> None:
    """Write ``data`` to ``path`` via a temp file and atomic rename."""
    target = Path(path)
    target.parent.mkdir(parents=True, exist_ok=True)
    tmp_name = f".{target.name}.tmp-{os.getpid()}-{threading.get_ident()}"
    tmp_path = target.with_name(tmp_name)
    try:
        with open(tmp_path, "wb") as handle:
            handle.write(data)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(tmp_path, target)
        fsync_directory(target.parent)
    except BaseException:
        try:
            tmp_path.unlink()
        except OSError:
            pass
        raise


def atomic_write_text(
    path: str | os.PathLike[str], text: str, encoding: str = "utf-8"
) -> None:
    atomic_write_bytes(path, text.encode(encoding))


def atomic_write_json(
    path: str | os.PathLike[str], payload: Any, *, indent: int = 2
) -> None:
    """Serialise ``payload`` as JSON and land it with one atomic replace."""
    text = json.dumps(payload, ensure_ascii=False, indent=indent) + "\n"
    atomic_write_text(path, text)


def read_json_file(path: str | os.PathLike[str]) -> Any:
    with open(path, "r", encoding="utf-8") as handle:
        return json.load(handle)


def safe_filename_identifier(value: str, *, fallback: str = "source") -> str:
    """Turn an external id (node name, batch id, file stem) into a safe name."""
    cleaned = "".join(ch if (ch.isalnum() or ch in "._-") else "_" for ch in str(value))
    cleaned = cleaned.strip("._-")[:120]
    return cleaned or fallback


def content_hash(value: str) -> str:
    return hashlib.sha1(value.encode("utf-8")).hexdigest()[:10]


def batch_file_name(batch_id: str) -> str:
    """Stable, collision-resistant file name for a batch id."""
    safe = safe_filename_identifier(batch_id, fallback="batch")
    if safe == batch_id and "/" not in batch_id:
        return f"{safe}.json"
    return f"{safe}-{content_hash(batch_id)}.json"


def decode_bytes(raw: bytes) -> str:
    """Decode legacy bytes tolerantly (UTF-8 BOM, GBK/GB18030, UTF-16)."""
    if raw.startswith((b"\xff\xfe", b"\xfe\xff")):
        return raw.decode("utf-16", errors="replace")
    for encoding in ("utf-8-sig", "gb18030", "utf-16"):
        try:
            return raw.decode(encoding)
        except (UnicodeDecodeError, UnicodeError):
            continue
    return raw.decode("utf-8", errors="replace")
