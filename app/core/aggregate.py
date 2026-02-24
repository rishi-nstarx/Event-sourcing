"""
=============================================================================
 AGGREGATE — The Domain Object in Event Sourcing
=============================================================================

An Aggregate is the central tactical pattern in Domain-Driven Design (DDD)
and the core building block in event sourcing.

WHAT IS AN AGGREGATE?
  An aggregate is a cluster of domain objects that is treated as a single unit
  for data changes. In our case, a BankAccount is an aggregate.

HOW DOES IT WORK IN EVENT SOURCING?
  Traditional ORM approach:
    account = db.query(Account).get(id)   # Load current state directly
    account.balance += 100                 # Mutate in place
    db.commit()                            # Save current state

  Event Sourcing approach:
    events = event_store.get_events(id)    # Load ALL events for this entity
    account = BankAccount()                # Create empty aggregate
    account.load_from_history(events)      # Replay events to rebuild state
    account.deposit(100)                   # This produces a NEW event
    event_store.append(account.uncommitted_events)  # Store the new event

THE KEY INSIGHT:
  The aggregate's state is DERIVED from its events, not stored directly.
  State = f(Event₁, Event₂, Event₃, ..., Eventₙ)

AGGREGATE RULES:
  1. All state changes MUST go through events (no direct mutation).
  2. The aggregate validates business rules BEFORE producing events.
  3. Events produced by one command are stored atomically (all or nothing).
  4. External systems interact with aggregates only through commands.
=============================================================================
"""

from __future__ import annotations

from abc import ABC, abstractmethod
from typing import Any

from app.core.events import DomainEvent


class Aggregate(ABC):
    """
    Abstract base class for all aggregates.

    Subclasses must implement `_apply_event(event)` to define how each
    event type mutates the aggregate's internal state.

    LIFECYCLE:
      1. Create: `aggregate = MyAggregate()`
      2. Load:   `aggregate.load_from_history(events)`  — replays past events
      3. Act:    `aggregate.do_something()`              — validates & produces events
      4. Save:   `event_store.append(aggregate.uncommitted_events)`
      5. Publish: `event_bus.publish_many(aggregate.uncommitted_events)`
      6. Clear:  `aggregate.clear_uncommitted_events()`
    """

    def __init__(self) -> None:
        # The current version of the aggregate (incremented with each event)
        # Version 0 means "brand new, no events applied yet"
        self.version: int = 0

        # Unique identifier for this aggregate instance
        self.id: str = ""

        # Events produced by the current command, not yet persisted
        # These are the events waiting to be appended to the event store
        self._uncommitted_events: list[DomainEvent] = []

    @property
    def uncommitted_events(self) -> list[DomainEvent]:
        """
        Events that have been produced but not yet saved to the event store.

        After calling a command method (like deposit()), new events accumulate
        here. The command handler is responsible for:
          1. Persisting them to the event store
          2. Publishing them to the event bus
          3. Calling clear_uncommitted_events()
        """
        return list(self._uncommitted_events)

    def clear_uncommitted_events(self) -> None:
        """Clear the list after events have been persisted and published."""
        self._uncommitted_events.clear()

    def load_from_history(self, events: list[DomainEvent]) -> None:
        """
        Rebuild the aggregate's state by replaying historical events.

        THIS IS THE MAGIC OF EVENT SOURCING.

        Instead of loading a row from a database, we replay every event
        that ever happened to this aggregate, one by one, to reconstruct
        its current state.

        Example for a bank account with 3 events:
          Event 1: AccountCreated(owner="Alice", balance=0)
              → state: {owner: "Alice", balance: 0}
          Event 2: MoneyDeposited(amount=100)
              → state: {owner: "Alice", balance: 100}
          Event 3: MoneyWithdrawn(amount=30)
              → state: {owner: "Alice", balance: 70}

        After replaying all 3 events, the aggregate's state is:
          owner="Alice", balance=70, version=3

        NOTE: These events come from the event store and were already
        persisted, so they DON'T go into _uncommitted_events.
        """
        for event in events:
            self._apply_event(event)
            self.version = event.version

    def _raise_event(self, event: DomainEvent) -> None:
        """
        Apply a NEW event to the aggregate and queue it for persistence.

        This is called by command methods (e.g., deposit()) after validating
        business rules. The flow is:
          1. Validate business rules
          2. Create the event
          3. Call _raise_event(event)
             a. The event is applied to update internal state
             b. The event is added to _uncommitted_events

        WHY APPLY IMMEDIATELY?
        If a command produces multiple events (e.g., a transfer produces
        both MoneyTransferredOut), later events in the same command might
        depend on state changes from earlier events. By applying immediately,
        the aggregate state is always consistent.
        """
        self._apply_event(event)
        self._uncommitted_events.append(event)

    @abstractmethod
    def _apply_event(self, event: DomainEvent) -> None:
        """
        Apply a single event to update the aggregate's internal state.

        Subclasses implement this with a dispatch pattern:

            def _apply_event(self, event):
                if event.event_type == "AccountCreated":
                    self._on_account_created(event)
                elif event.event_type == "MoneyDeposited":
                    self._on_money_deposited(event)
                ...

        IMPORTANT RULES:
          - This method must be DETERMINISTIC (same event → same state change)
          - This method must have NO SIDE EFFECTS (no I/O, no external calls)
          - This method must NOT validate business rules (events are facts)
          - This method must NOT raise exceptions (events represent things
            that already happened)
        """
        ...

    def to_snapshot(self) -> dict[str, Any]:
        """
        Serialize the aggregate's current state for snapshot storage.

        Subclasses should override this to include all relevant state.
        See snapshot_store.py for how snapshots are used.
        """
        return {"id": self.id, "version": self.version}

    @classmethod
    def from_snapshot(cls, state: dict[str, Any]) -> "Aggregate":
        """
        Restore an aggregate from a snapshot.

        Subclasses should override this to restore all relevant state.
        """
        aggregate = cls()
        aggregate.id = state.get("id", "")
        aggregate.version = state.get("version", 0)
        return aggregate
