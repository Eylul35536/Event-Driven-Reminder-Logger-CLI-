import asyncio
from dataclasses import dataclass
from datetime import datetime, timedelta

from event_bus import EventBus
from events import make_event
from handlers import print_handler, file_log_handler


@dataclass
class Reminder:
    message: str
    due_at: datetime


async def stdin_producer(bus: EventBus) -> None:
    """
    Reads commands from the user without blocking the event loop.
    Commands:
      - add <seconds> <message>
      - list
      - help
      - quit
    """
    loop = asyncio.get_running_loop()
    await bus.emit(make_event("INFO", message="Type 'help' to see commands."))

    while True:
        # run input() in a thread so asyncio loop is not blocked
        raw = await loop.run_in_executor(None, input, "> ")
        raw = raw.strip()

        await bus.emit(make_event("USER_COMMAND", raw=raw))

        if raw.lower() in {"quit", "exit"}:
            await bus.emit(make_event("STOP"))
            return


async def heartbeat_producer(bus: EventBus, every_seconds: int = 5) -> None:
    """Emits a HEARTBEAT event periodically."""
    while True:
        await asyncio.sleep(every_seconds)
        await bus.emit(make_event("HEARTBEAT", every=every_seconds))


async def reminder_scheduler(bus: EventBus, reminders: list[Reminder]) -> None:
    """
    Checks due reminders and emits REMINDER_DUE events.
    This is intentionally simple and visible for learning purposes.
    """
    while True:
        await asyncio.sleep(1)
        now = datetime.now()
        due = [r for r in reminders if r.due_at <= now]
        for r in due:
            await bus.emit(make_event("REMINDER_DUE", message=r.message, due_at=r.due_at.isoformat()))
            reminders.remove(r)


def register_handlers(bus: EventBus, reminders: list[Reminder]) -> None:
    # log everything (wildcard)
    bus.on("*", file_log_handler)

    # also print key events
    bus.on("INFO", print_handler)
    bus.on("HEARTBEAT", print_handler)
    bus.on("REMINDER_DUE", print_handler)

    async def on_user_command(event):
        raw = event.data["raw"]

        if raw.lower() == "help":
            await bus.emit(make_event(
                "INFO",
                message=(
                    "Commands:\n"
                    "  add <seconds> <message>  -> schedule a reminder\n"
                    "  list                    -> list reminders\n"
                    "  help                    -> show this help\n"
                    "  quit                    -> exit app"
                )
            ))
            return

        if raw.lower() == "list":
            if not reminders:
                await bus.emit(make_event("INFO", message="No reminders scheduled."))
                return
            lines = []
            for i, r in enumerate(reminders, 1):
                lines.append(f"{i}. due_at={r.due_at.strftime('%H:%M:%S')} msg={r.message}")
            await bus.emit(make_event("INFO", message="\n".join(lines)))
            return

        if raw.lower().startswith("add "):
            # add <seconds> <message>
            parts = raw.split(maxsplit=2)
            if len(parts) < 3:
                await bus.emit(make_event("INFO", message="Usage: add <seconds> <message>"))
                return

            try:
                seconds = int(parts[1])
                if seconds <= 0:
                    raise ValueError
            except ValueError:
                await bus.emit(make_event("INFO", message="Seconds must be a positive integer."))
                return

            message = parts[2]
            due_at = datetime.now() + timedelta(seconds=seconds)
            reminders.append(Reminder(message=message, due_at=due_at))

            await bus.emit(make_event("INFO", message=f"Reminder scheduled in {seconds}s: '{message}'"))
            return

        if raw.lower() in {"quit", "exit"}:
            # STOP is emitted by stdin_producer, so nothing else to do here
            return

        await bus.emit(make_event("INFO", message="Unknown command. Type 'help'."))

    bus.on("USER_COMMAND", on_user_command)


async def main() -> None:
    bus = EventBus()
    reminders: list[Reminder] = []

    register_handlers(bus, reminders)

    # Start producers
    producers = [
        asyncio.create_task(stdin_producer(bus)),
        asyncio.create_task(heartbeat_producer(bus, every_seconds=5)),
        asyncio.create_task(reminder_scheduler(bus, reminders)),
    ]

    # Dispatcher (the “event loop consumer”)
    dispatcher = asyncio.create_task(bus.dispatch_forever(stop_event_name="STOP"))

    # Wait for dispatcher to stop (quit)
    await dispatcher

    # Cancel background tasks cleanly
    for t in producers:
        t.cancel()
    await asyncio.gather(*producers, return_exceptions=True)

    print("Bye 👋 (events were logged to events.log)")


if __name__ == "__main__":
    asyncio.run(main())
