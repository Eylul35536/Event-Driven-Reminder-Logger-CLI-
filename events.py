from __future__ import annotations
from dataclasses import dataclass
from datetime import datetime
from typing import Any


@dataclass(frozen=True)
class Event:
    """Base event type."""
    name: str
    ts: datetime
    data: dict[str, Any]


def make_event(name: str, **data: Any) -> Event:
    return Event(name=name, ts=datetime.now(), data=data)
