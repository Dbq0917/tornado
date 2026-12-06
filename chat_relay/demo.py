"""Seed a realistic customer-service scenario into a relay store.

The seeded directory contains:

* ``legacy/old_service_chat.txt`` — the old line-based ``seq + content``
  storage, encoded GBK (the "new program reads garbled" file), with no
  type/sender fields;
* a migrated ticket ``WO-2026-001`` whose first rows come from that legacy
  file and whose later rows are the six messages that arrived during a
  two-second underground-garage outage;
* ``tickets/WO-CORRUPT-DEMO.log`` — a journal with one garbage line wedged
  between valid records, proving the bad record is isolated.
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

from chat_relay.journal import journal_filename
from chat_relay.legacy import import_legacy_file
from chat_relay.relay import ChatRelay

DEMO_TICKET = "WO-2026-001"
CORRUPT_DEMO_TICKET = "WO-CORRUPT-DEMO"
PIPE_LEGACY_TICKET = "WO-LEGACY-PIPE"

#: The six messages the peer sent while the garage signal was gone.
OUTAGE_MESSAGES = [
    "客服在吗？我这边信号好像断了",
    "刚才发的几条不知道你们收到没有",
    "我在地下车库B2，信号只有一格",
    "工单 WO-2026-001 是关于发票开错抬头的",
    "麻烦恢复后把我的消息补齐，谢谢",
    "我还在原地等回复",
]

LEGACY_ROWS = [
    (1, "你好，我要查一张工单"),
    (2, "工单是上周提交的，一直没处理"),
    (3, "我记得早年系统是按行存序号和内容的"),
]


def seed_legacy_file(legacy_dir: Path) -> Path:
    legacy_dir.mkdir(parents=True, exist_ok=True)
    path = legacy_dir / "old_service_chat_gbk.txt"
    text = "\r\n".join(f"{seq}\t{content}" for seq, content in LEGACY_ROWS) + "\r\n"
    # GB18030 is a superset of GBK and encodes every Chinese character used.
    path.write_bytes(text.encode("gb18030"))

    # A second old file using pipe separators and UTF-8, with an explicit
    # empty type column style reduced to plain seq|content rows.
    pipe_path = legacy_dir / "old_rows_pipe.txt"
    pipe_rows = ["1|旧系统的第二条留言", "2|序号接着排，内容在竖线后面"]
    pipe_path.write_text("\n".join(pipe_rows) + "\n", encoding="utf-8")
    return path


def seed_corrupt_journal(store_dir: Path) -> Path:
    tickets_dir = store_dir / "tickets"
    tickets_dir.mkdir(parents=True, exist_ok=True)
    path = tickets_dir / journal_filename(CORRUPT_DEMO_TICKET)

    def envelope(seq: int, content: str) -> str:
        from chat_relay.models import Message

        message = Message(
            seq=seq,
            id=f"demo-corrupt-{seq}",
            ticket_id=CORRUPT_DEMO_TICKET,
            content=content,
            sender="customer",
        )
        return json.dumps(message.to_envelope(), ensure_ascii=False, separators=(",", ":"))

    lines = [
        envelope(1, "坏行之前的正常消息"),
        "这是写到一半跳闸留下的半截记录{{{broken",
        envelope(2, "坏行之后的消息照样能读出来"),
        envelope(3, "第三条后续消息也没有被堵住"),
    ]
    path.write_text("\n".join(lines) + "\n", encoding="utf-8")
    return path


def seed_demo(store_dir: Path | str) -> dict[str, Any]:
    """Create the full demo layout and return a small summary."""
    root = Path(store_dir)
    root.mkdir(parents=True, exist_ok=True)
    relay = ChatRelay(root)

    legacy_path = seed_legacy_file(root / "legacy")
    report = import_legacy_file(
        relay, legacy_path, DEMO_TICKET, default_sender="customer"
    )
    import_legacy_file(
        relay, root / "legacy" / "old_rows_pipe.txt", PIPE_LEGACY_TICKET,
        default_sender="customer",
    )

    published = 0
    for index, content in enumerate(OUTAGE_MESSAGES, start=1):
        result = relay.publish(
            DEMO_TICKET,
            content,
            message_id=f"demo-outage-{index}",
            sender="customer",
            type="text",
            ts=1_765_000_000 + index,
        )
        if not result.duplicate:
            published += 1

    corrupt_path = seed_corrupt_journal(root)
    state = relay.state(CORRUPT_DEMO_TICKET)
    main_state = relay.state(DEMO_TICKET)
    relay.close()
    return {
        "store": str(root),
        "ticket": DEMO_TICKET,
        "pipe_ticket": PIPE_LEGACY_TICKET,
        "legacy_file": str(legacy_path),
        "legacy_imported": report.imported,
        "outage_messages_published": published,
        "corrupt_demo_journal": str(corrupt_path),
        "corrupt_lines_detected": state["corrupt_count"],
        "main_ticket_messages": main_state["message_count"],
        "main_ticket_head_seq": main_state["head_seq"],
    }
