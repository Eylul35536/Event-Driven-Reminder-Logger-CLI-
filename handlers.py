from __future__ import annotations
from pathlib import Path
from events import Event

LOG_PATH = Path("events.log")


async def print_handler(event: Event) -> None:
    # Human-friendly output
    ts = event.ts.strftime("%H:%M:%S")
    print(f"[{ts}] EVENT={event.name} data={event.data}")


async def file_log_handler(event: Event) -> None:
    # Simple append-only log
    line = f"{event.ts.isoformat()} | {event.name} | {event.data}\n"
    LOG_PATH.write_text(LOG_PATH.read_text() + line if LOG_PATH.exists() else line)
