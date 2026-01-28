import asyncio
from collections.abc import Awaitable, Callable
from typing import Dict, List

from events import Event


Handler = Callable[[Event], Awaitable[None]]


class EventBus:
    """
    A tiny event bus built on top of asyncio.Queue.
    - Producers put Event objects into the queue
    - The dispatcher consumes events and routes them to handlers
    """
    def __init__(self) -> None:
        self.queue: asyncio.Queue[Event] = asyncio.Queue()
        self.handlers: Dict[str, List[Handler]] = {}

    def on(self, event_name: str, handler: Handler) -> None:
        self.handlers.setdefault(event_name, []).append(handler)

    async def emit(self, event: Event) -> None:
        await self.queue.put(event)

    async def dispatch_forever(self, stop_event_name: str = "STOP") -> None:
        while True:
            event = await self.queue.get()
            try:
                if event.name == stop_event_name:
                    # graceful shutdown
                    return

                for handler in self.handlers.get(event.name, []):
                    await handler(event)

                # wildcard handlers (listen to everything)
                for handler in self.handlers.get("*", []):
                    await handler(event)
            finally:
                self.queue.task_done()
