"""
=============================================================================
 EVENT STORE — The Append-Only Database
=============================================================================

The Event Store is the PERSISTENCE layer of an event-sourced system. It is
fundamentally different from a traditional database:

  TRADITIONAL DB:              EVENT STORE:
  ┌─────────────┐              ┌─────────────────────┐
  │ UPDATE row  │              │ APPEND new event    │
  │ SET balance │              │ "MoneyDeposited"    │
  │   = 150     │              │ amount: 50          │
  └─────────────┘              └─────────────────────┘
  (old value lost!)            (nothing is ever lost!)

KEY PRINCIPLES:
  1. APPEND-ONLY: Events are only ever inserted, never updated or deleted.
  2. ORDERED: Events for each aggregate have a sequential version number.
  3. OPTIMISTIC CONCURRENCY: We check that no one else has written events
     since we last read, preventing lost updates without locking.

DATA MODEL:
  Each event row contains:
  - event_id:       UUID primary key
  - aggregate_id:   Which entity this event belongs to
  - aggregate_type: The type of aggregate (for filtering)
  - event_type:     e.g., "MoneyDeposited"
  - version:        Sequential within the aggregate stream (1, 2, 3, ...)
  - timestamp:      When the event was created
  - data:           JSON payload with event-specific data
=============================================================================
"""

from __future__ import annotations

import json
from typing import Optional

import aiosqlite

from app.core.events import DomainEvent


class EventStore:
    """
    Append-only event store backed by SQLite.

    This is the single source of truth in an event-sourced system. All state
    changes flow through here as immutable events.

    CONCURRENCY CONTROL:
    When appending events, we pass `expected_version` — the version of the
    aggregate we loaded before making changes. If someone else has written
    events in the meantime, the actual version in the DB will be higher than
    our expected version, and we raise a ConcurrencyError. This is called
    "optimistic locking" because we optimistically assume no conflict and
    only check at write time.

    WHY SQLITE?
    For learning! In production, you'd use PostgreSQL, EventStoreDB, or a
    similar system. The concepts are identical regardless of the backend.
    """

    def __init__(self, db_path: str = "event_store.db") -> None:
        self.db_path = db_path

    async def initialize(self) -> None:
        """
        Create the events table if it doesn't exist.

        Note the UNIQUE constraint on (aggregate_id, version) — this is how
        we enforce optimistic concurrency at the database level. If two
        processes try to write the same version simultaneously, one will
        get a constraint violation.
        """
        async with aiosqlite.connect(self.db_path) as db:
            await db.execute("""
                CREATE TABLE IF NOT EXISTS events (
                    event_id       TEXT PRIMARY KEY,
                    aggregate_id   TEXT NOT NULL,
                    aggregate_type TEXT NOT NULL,
                    event_type     TEXT NOT NULL,
                    version        INTEGER NOT NULL,
                    timestamp      TEXT NOT NULL,
                    data           TEXT NOT NULL,

                    -- This constraint enforces optimistic concurrency:
                    -- No two events can have the same version for the same aggregate.
                    UNIQUE(aggregate_id, version)
                )
            """)
            # Index for fast loading of an aggregate's event stream
            await db.execute("""
                CREATE INDEX IF NOT EXISTS idx_events_aggregate
                ON events (aggregate_id, version)
            """)
            # Index for replaying ALL events in global order (used by projections)
            await db.execute("""
                CREATE INDEX IF NOT EXISTS idx_events_rowid
                ON events (rowid)
            """)
            await db.commit()

    async def append(
        self,
        aggregate_id: str,
        events: list[DomainEvent],
        expected_version: int,
    ) -> list[DomainEvent]:
        """
        Append new events to an aggregate's stream.

        OPTIMISTIC CONCURRENCY FLOW:
          1. Caller loads the aggregate (reading events up to some version N).
          2. Caller makes changes, producing new events.
          3. Caller calls append(aggregate_id, new_events, expected_version=N).
          4. We verify that the current max version is still N.
          5. If yes: write events with versions N+1, N+2, ...
          6. If no:  raise ConcurrencyError (someone else wrote first).

        This is safe even for concurrent writers because the UNIQUE constraint
        on (aggregate_id, version) acts as a final safeguard.

        Args:
            aggregate_id:     The aggregate to append to.
            events:           List of new domain events.
            expected_version: The version we expect the aggregate to be at.

        Returns:
            The events with their final version numbers assigned.

        Raises:
            ConcurrencyError: If the aggregate has been modified since we read it.
        """
        if not events:
            return []

        async with aiosqlite.connect(self.db_path) as db:
            # Step 1: Check the current version in the store
            cursor = await db.execute(
                "SELECT COALESCE(MAX(version), 0) FROM events WHERE aggregate_id = ?",
                (aggregate_id,),
            )
            row = await cursor.fetchone()
            current_version = row[0] if row else 0

            # Step 2: Concurrency check
            if current_version != expected_version:
                raise ConcurrencyError(
                    f"Concurrency conflict on aggregate '{aggregate_id}': "
                    f"expected version {expected_version}, "
                    f"but store has version {current_version}. "
                    f"Another process has modified this aggregate."
                )

            # Step 3: Assign version numbers and persist
            versioned_events: list[DomainEvent] = []
            next_version = expected_version

            for event in events:
                next_version += 1
                # Create a new event with the assigned version
                # (events are frozen/immutable, so we create a copy)
                versioned = event.model_copy(update={"version": next_version})
                versioned_events.append(versioned)

                await db.execute(
                    """
                    INSERT INTO events
                        (event_id, aggregate_id, aggregate_type, event_type,
                         version, timestamp, data)
                    VALUES (?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        versioned.event_id,
                        versioned.aggregate_id,
                        versioned.aggregate_type,
                        versioned.event_type,
                        versioned.version,
                        versioned.timestamp,
                        json.dumps(versioned.data),
                    ),
                )

            await db.commit()
            return versioned_events

    async def get_events(
        self,
        aggregate_id: str,
        after_version: int = 0,
    ) -> list[DomainEvent]:
        """
        Load events for a specific aggregate, optionally starting after a version.

        This is how we RECONSTRUCT an aggregate's state:
          1. Load all events for the aggregate (or events after a snapshot version).
          2. Apply them one by one to rebuild the current state.

        The `after_version` parameter is used with snapshots:
          - Load the snapshot (which captures state at version N).
          - Then load only events AFTER version N.
          - This avoids replaying the entire history every time.

        Args:
            aggregate_id:  The aggregate to load events for.
            after_version: Only return events with version > this value.
                           Default 0 means "load all events".

        Returns:
            Ordered list of DomainEvent objects.
        """
        async with aiosqlite.connect(self.db_path) as db:
            cursor = await db.execute(
                """
                SELECT event_id, aggregate_id, aggregate_type, event_type,
                       version, timestamp, data
                FROM events
                WHERE aggregate_id = ? AND version > ?
                ORDER BY version ASC
                """,
                (aggregate_id, after_version),
            )
            rows = await cursor.fetchall()

            return [
                DomainEvent(
                    event_id=row[0],
                    aggregate_id=row[1],
                    aggregate_type=row[2],
                    event_type=row[3],
                    version=row[4],
                    timestamp=row[5],
                    data=json.loads(row[6]),
                )
                for row in rows
            ]

    async def get_all_events(self) -> list[DomainEvent]:
        """
        Load ALL events across ALL aggregates, in insertion order.

        This is used for:
          1. REBUILDING PROJECTIONS from scratch — the "nuclear option" when
             a projection's logic changes and you need to recompute everything.
          2. DATA MIGRATION — processing every event to transform or export.

        Events are ordered by rowid, which reflects insertion order. This
        gives us a globally consistent timeline of everything that happened.

        WARNING: In a large system, this would be paginated. For learning,
        we load everything at once.
        """
        async with aiosqlite.connect(self.db_path) as db:
            cursor = await db.execute(
                """
                SELECT event_id, aggregate_id, aggregate_type, event_type,
                       version, timestamp, data
                FROM events
                ORDER BY rowid ASC
                """
            )
            rows = await cursor.fetchall()

            return [
                DomainEvent(
                    event_id=row[0],
                    aggregate_id=row[1],
                    aggregate_type=row[2],
                    event_type=row[3],
                    version=row[4],
                    timestamp=row[5],
                    data=json.loads(row[6]),
                )
                for row in rows
            ]


class ConcurrencyError(Exception):
    """
    Raised when an optimistic concurrency conflict is detected.

    HOW TO HANDLE THIS:
    The typical strategy is "retry":
      1. Catch ConcurrencyError
      2. Reload the aggregate from the event store (getting the latest version)
      3. Re-apply the command
      4. Try to append again

    In this learning application, we simply return an HTTP 409 Conflict
    response and let the client retry.
    """

    pass
