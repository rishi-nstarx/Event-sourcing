"""
=============================================================================
 EVENT BUS — Decoupled Event Publishing
=============================================================================

The Event Bus is the messaging backbone that connects the WRITE side (which
produces events) to the READ side (which consumes events to build projections).

FLOW:
  Command → Aggregate → Event Store → Event Bus → Projection(s)
                                          ↓
                                     [subscriber 1]  → Updates read model A
                                     [subscriber 2]  → Updates read model B
                                     [subscriber 3]  → Sends notification email

WHY AN EVENT BUS?
  - DECOUPLING: The write side doesn't know (or care) what the read side does
    with the events. You can add/remove projections without changing any
    command handling code.
  - EXTENSIBILITY: Need to send an email on every deposit? Just subscribe a
    new handler — no modification to existing code.
  - SINGLE RESPONSIBILITY: Each handler does one thing.

IN-PROCESS vs. DISTRIBUTED:
  This implementation is IN-PROCESS (handlers run in the same Python process).
  In production, you'd use RabbitMQ, Kafka, or similar for cross-service
  event distribution. The interface remains the same.
=============================================================================
"""

from __future__ import annotations

import asyncio
import logging
from collections import defaultdict
from typing import Any, Callable, Coroutine

from app.core.events import DomainEvent

logger = logging.getLogger(__name__)

# Type alias for event handler functions
EventHandler = Callable[[DomainEvent], Coroutine[Any, Any, None]]


class EventBus:
    """
    In-process asynchronous event bus.

    Handlers are organized by event_type. When an event is published,
    all handlers subscribed to that event_type are invoked.

    ORDERING GUARANTEE:
    Handlers for a single event are invoked concurrently (using asyncio.gather).
    If you need strict ordering between handlers, you should combine them
    into a single handler or use a sequential processing strategy.

    ERROR HANDLING:
    Handler errors are logged but don't propagate — a failing projection
    should NOT prevent the event from being stored or other projections
    from being updated. In production, you'd have retry mechanisms and
    dead-letter queues.
    """

    def __init__(self) -> None:
        # Dict mapping event_type → list of handler functions
        # Example: {"MoneyDeposited": [projection_handler, notification_handler]}
        self._handlers: dict[str, list[EventHandler]] = defaultdict(list)

    def subscribe(self, event_type: str, handler: EventHandler) -> None:
        """
        Register a handler for a specific event type.

        Args:
            event_type: The event type string to listen for (e.g., "MoneyDeposited")
            handler:    An async function that takes a DomainEvent and returns None
        """
        self._handlers[event_type].append(handler)
        logger.info(
            f"EventBus: subscribed {handler.__qualname__} to '{event_type}'"
        )

    def subscribe_all(self, handler: EventHandler) -> None:
        """
        Register a handler that receives ALL event types.

        Useful for:
          - Audit logging (record every event regardless of type)
          - General-purpose projections that handle multiple event types
          - Event forwarding to external systems

        Internally, we use the special key "__all__" to track these handlers.
        """
        self._handlers["__all__"].append(handler)
        logger.info(
            f"EventBus: subscribed {handler.__qualname__} to ALL events"
        )

    async def publish(self, event: DomainEvent) -> None:
        """
        Publish an event to all subscribed handlers.

        This method:
          1. Collects handlers for the specific event_type + catch-all handlers
          2. Runs all handlers concurrently
          3. Logs any errors but doesn't re-raise them

        IMPORTANT: In a real system, you might want to:
          - Persist failed events to a retry queue
          - Track which projections are "caught up" vs. "behind"
          - Implement backpressure if handlers can't keep up
        """
        # Get handlers for this specific event type + catch-all handlers
        handlers = (
            self._handlers.get(event.event_type, [])
            + self._handlers.get("__all__", [])
        )

        if not handlers:
            logger.debug(
                f"EventBus: no handlers for event type '{event.event_type}'"
            )
            return

        # Run all handlers concurrently
        results = await asyncio.gather(
            *[self._safe_handle(handler, event) for handler in handlers],
            return_exceptions=True,
        )

        # Log any failures
        for i, result in enumerate(results):
            if isinstance(result, Exception):
                logger.error(
                    f"EventBus: handler {handlers[i].__qualname__} failed "
                    f"for event {event.event_type}: {result}"
                )

    async def publish_many(self, events: list[DomainEvent]) -> None:
        """
        Publish multiple events in order.

        Events are published sequentially to maintain causal ordering.
        Within each event, handlers still run concurrently.

        This is important for correctness: if a deposit and withdrawal
        happen in sequence, projections must process them in that order.
        """
        for event in events:
            await self.publish(event)

    @staticmethod
    async def _safe_handle(
        handler: EventHandler, event: DomainEvent
    ) -> None:
        """Wrapper that catches exceptions from individual handlers."""
        try:
            await handler(event)
        except Exception as e:
            logger.exception(
                f"EventBus: error in handler {handler.__qualname__}: {e}"
            )
            raise
