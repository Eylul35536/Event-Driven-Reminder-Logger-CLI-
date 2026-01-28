
# Event-Driven Reminder & Logger (Python)

This is a small **event-driven** CLI application written in Python.
It demonstrates:
- **Event loop** (asyncio)
- **Events** (HEARTBEAT, USER_COMMAND, REMINDER_DUE, INFO)
- **Event bus / dispatcher** that routes events to handlers

## How it works
Producers generate events:
- `stdin_producer` -> USER_COMMAND events from user input
- `heartbeat_producer` -> HEARTBEAT events every 5 seconds
- `reminder_scheduler` -> REMINDER_DUE events when reminder time arrives

The dispatcher (`EventBus.dispatch_forever`) consumes events from an `asyncio.Queue`
and triggers the correct handlers.

## Run
```bash
python app.py
