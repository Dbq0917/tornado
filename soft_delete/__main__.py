"""Allow execution via ``python -m soft_delete``."""

from __future__ import annotations

from soft_delete.cli import main

if __name__ == "__main__":
    raise SystemExit(main())
