"""Reader for the old line-based ranking format.

The legacy board stored one link per line with its count appended after
it, for example::

    https://news.example.com/ai 10
    https://news.example.com/price\t3
    https://old.example.com/page,12

The parser accepts the common separator shapes (whitespace/tab, comma,
semicolon, pipe, parenthesised counts and a glued ``#number`` suffix),
tolerates several text encodings and reports unparseable lines instead of
failing the whole import: one rotten line only wastes itself.
"""

from __future__ import annotations

import re
from pathlib import Path

from hot_rank.models import LegacyLineError, LegacyParseResult, LegacyRecord
from hot_rank.util import decode_bytes

#: ``<link><separator><non-negative integer>`` at end of line.  The
#: separator run is whitespace (including tabs), comma, semicolon or pipe.
_SEPARATED_COUNT = re.compile(
    r"^(?P<link>.+?)[\s,;|]+(?P<count>\+?\d+)\s*$"
)

#: ``<link> (12)`` style suffix.
_PAREN_COUNT = re.compile(r"^(?P<link>.+?)\s*\((?P<count>\d+)\)\s*$")

#: Glued ``<link>#12`` suffix (fragment-style count marker).
_HASH_SUFFIX = re.compile(r"^(?P<link>.+?)#(?P<count>\d+)$")

#: Fully glued numeric suffix where the digit run is directly attached to a
#: letter/bracket, e.g. ``https://x/article12``.  A port such as
#: ``http://host:8080`` does not match because the char before the digits is
#: ``:``.
_GLUED_DIGITS = re.compile(r"^(?P<link>\S*?[A-Za-z\])\}])(?P<count>\d+)$")

_COMMENT_PREFIXES = ("#", "//")


def split_legacy_line(line: str) -> tuple[str, int] | None:
    """Split one legacy line into ``(link, count)`` or return ``None``."""
    text = line.strip()
    if not text:
        return None
    for pattern in (
        _SEPARATED_COUNT,
        _PAREN_COUNT,
        _HASH_SUFFIX,
        _GLUED_DIGITS,
    ):
        match = pattern.match(text)
        if match:
            link = match.group("link").strip()
            count = int(match.group("count"))
            if link:
                return link, count
    return None


def parse_legacy_text(text: str) -> LegacyParseResult:
    """Parse legacy line text; good lines become records, bad lines errors."""
    result = LegacyParseResult()
    for lineno, raw_line in enumerate(text.splitlines(), start=1):
        stripped = raw_line.strip()
        if not stripped:
            continue
        if stripped.startswith(_COMMENT_PREFIXES):
            continue
        parsed = split_legacy_line(raw_line)
        if parsed is None:
            result.errors.append(
                LegacyLineError(
                    lineno=lineno,
                    raw=stripped,
                    reason="cannot split line into link and trailing count",
                )
            )
            continue
        link, count = parsed
        result.records.append(
            LegacyRecord(link=link, count=count, lineno=lineno, raw=stripped)
        )
    return result


def read_legacy_file(path: str | Path) -> LegacyParseResult:
    """Read and parse a legacy file, tolerating common encodings."""
    raw = Path(path).read_bytes()
    return parse_legacy_text(decode_bytes(raw))
