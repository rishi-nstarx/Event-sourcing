"""
=============================================================================
 SNAPSHOT STORE — Performance Optimization for Event Sourcing
=============================================================================

THE PROBLEM:
  As aggregates accumulate events over time, loading them gets slower.
  Imagine a bank account with 10,000 transactions — to get the current
  balance, you'd need to replay all 10,000 events every time!

THE SOLUTION — SNAPSHOTS:
  Periodically save a "photograph" of the aggregate's current state.
  Then, to load the aggregate:
    1. Load the latest snapshot (e.g., state at version 9,950)
    2. Load only events AFTER that snapshot (events 9,951 to 10,000)
    3. Apply those 50 events to the snapshot state

  This reduces the work from replaying 10,000 events to restoring 1
  snapshot + replaying 50 events. Huge performance win!

SNAPSHOT FREQUENCY:
  - Too often: Wastes storage and write I/O
  - Too rarely: Doesn't help with read performance
  - Sweet spot: Every N events (e.g., every 50 or 100)

IMPORTANT CAVEAT:
  Snapshots are an OPTIMIZATION. They are NOT the source of truth.
  If a snapshot is corrupted or lost, you can always rebuild from events.
  The events are the truth; snapshots are just a cache.

SCHEMA EVOLUTION:
  When your aggregate's structure changes (new fields, renamed fields),
  old snapshots may become invalid. Strategies:
    1. Version your snapshot format
    2. Invalidate old snapshots (they'll be rebuilt from events)
    3. Write migration logic for old snapshot formats
=============================================================================
"""

from __future__ import annotations

import json

import aiosqlite


class SnapshotStore:
    """
    Snapshot store backed by SQLite.

    Stores serialized aggregate state at specific versions so we don't
    have to replay the entire event history every time.
    """

    # After this many new events since the last snapshot, a new one is taken
    SNAPSHOT_FREQUENCY: int = 50

    def __init__(self, db_path: str = "event_store.db") -> None:
        self.db_path = db_path

    async def initialize(self) -> None:
        """Create the snapshots table if it doesn't exist."""
        async with aiosqlite.connect(self.db_path) as db:
            await db.execute("""
                CREATE TABLE IF NOT EXISTS snapshots (
                    aggregate_id   TEXT NOT NULL,
                    aggregate_type TEXT NOT NULL,
                    version        INTEGER NOT NULL,
                    state          TEXT NOT NULL,
                    created_at     TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,

                    -- Only keep the latest snapshot per aggregate
                    PRIMARY KEY (aggregate_id)
                )
            """)
            await db.commit()

    async def save_snapshot(
        self,
        aggregate_id: str,
        aggregate_type: str,
        version: int,
        state: dict,
    ) -> None:
        """
        Save (or overwrite) a snapshot for an aggregate.

        We only keep ONE snapshot per aggregate (the latest one). Older
        snapshots are replaced because:
          - The latest snapshot + subsequent events is all we ever need
          - Keeping old snapshots wastes space

        Args:
            aggregate_id:   The aggregate's unique identifier
            aggregate_type: The type of aggregate (e.g., "BankAccount")
            version:        The aggregate version at snapshot time
            state:          Serialized aggregate state (dict → JSON)
        """
        async with aiosqlite.connect(self.db_path) as db:
            await db.execute(
                """
                INSERT INTO snapshots (aggregate_id, aggregate_type, version, state)
                VALUES (?, ?, ?, ?)
                ON CONFLICT(aggregate_id) DO UPDATE SET
                    version = excluded.version,
                    state = excluded.state,
                    created_at = CURRENT_TIMESTAMP
                """,
                (aggregate_id, aggregate_type, version, json.dumps(state)),
            )
            await db.commit()

    async def get_latest_snapshot(
        self, aggregate_id: str
    ) -> tuple[int, dict] | None:
        """
        Get the latest snapshot for an aggregate.

        Returns:
            A tuple of (version, state_dict) if a snapshot exists,
            or None if no snapshot has been taken yet.
        """
        async with aiosqlite.connect(self.db_path) as db:
            cursor = await db.execute(
                "SELECT version, state FROM snapshots WHERE aggregate_id = ?",
                (aggregate_id,),
            )
            row = await cursor.fetchone()

            if row is None:
                return None

            return row[0], json.loads(row[1])

    def should_take_snapshot(
        self, current_version: int, snapshot_version: int
    ) -> bool:
        """
        Determine whether it's time to take a new snapshot.

        STRATEGY: Take a snapshot every SNAPSHOT_FREQUENCY events since
        the last snapshot (or since the beginning if no snapshot exists).

        Args:
            current_version:  The aggregate's current version after applying events
            snapshot_version: The version at which the last snapshot was taken (0 if none)

        Returns:
            True if a new snapshot should be taken.

        Example with SNAPSHOT_FREQUENCY=50:
            current=49, snapshot=0  → 49 events since snapshot → False
            current=50, snapshot=0  → 50 events since snapshot → True  ← take snapshot!
            current=51, snapshot=50 →  1 event  since snapshot → False
            current=100, snapshot=50 → 50 events since snapshot → True ← take snapshot!
        """
        events_since_snapshot = current_version - snapshot_version
        return events_since_snapshot >= self.SNAPSHOT_FREQUENCY
