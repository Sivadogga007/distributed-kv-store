import asyncio
from typing import Dict, List, Callable, Awaitable, Any
import logging

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("EventBus")

class AsyncEventBus:
    def __init__(self):
        self._handlers: Dict[str, List[Callable[[Any], Awaitable[None]]]] = {}
        self._processed_messages: set = set()
        self._dead_letter_queue: List[Dict[str, Any]] = []

    def subscribe(self, event_type: str, handler: Callable[[Any], Awaitable[None]]):
        if event_type not in self._handlers:
            self._handlers[event_type] = []
        self._handlers[event_type].append(handler)

    async def publish(self, event_type: str, message_id: str, payload: Any):
        # At-least-once processing idempotency check
        if message_id in self._processed_messages:
            logger.info(f"Skipping duplicate message {message_id} on event {event_type}")
            return

        handlers = self._handlers.get(event_type, [])
        for handler in handlers:
            try:
                await handler(payload)
                self._processed_messages.add(message_id)
            except Exception as e:
                logger.error(f"Error handling event {event_type} (Message {message_id}): {e}")
                self._dead_letter_queue.append({
                    "event_type": event_type,
                    "message_id": message_id,
                    "payload": payload,
                    "error": str(e)
                })

    def get_dlq(self) -> List[Dict[str, Any]]:
        return list(self._dead_letter_queue)

event_bus = AsyncEventBus()
