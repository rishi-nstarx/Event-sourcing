"""
=============================================================================
 PROJECTIONS — Building Read Models from Events
=============================================================================

Projections are the bridge between the WRITE side (events) and the
READ side (queries). They subscribe to events via the Event Bus and
maintain denormalized read models optimized for specific queries.

HOW PROJECTIONS WORK:
  1. An event is published (e.g., MoneyDeposited)
  2. The projection receives the event
  3. It updates its read model tables (e.g., increment balance, add transaction)
  4. A query can now read the updated data instantly

  ┌───────────┐    ┌────────────┐    ┌────────────────┐    ┌──────────┐
  │ Event Bus │───>│ Projection │───>│ Read Model DB  │<───│ Query API│
  └───────────┘    └────────────┘    └────────────────┘    └──────────┘

EVENTUAL CONSISTENCY:
  Read models are EVENTUALLY CONSISTENT with the event store. There's a
  tiny delay between when an event is stored and when the projection
  processes it. In our in-process implementation, this is negligible.
  In distributed systems, this delay can be seconds or more.

REBUILD / REPLAY:
  One of the most powerful features of event sourcing is the ability to
  REBUILD projections from scratch. If you:
    - Found a bug in your projection logic → fix & rebuild
    - Need a new read model → create projection & replay all events
    - Corrupted read model data → just rebuild from events

  This is why projections are disposable — events are the source of truth.
=============================================================================
"""

from __future__ import annotations

import json
import logging

import aiosqlite

from app.core.events import DomainEvent
from app.projections.read_models import (
    AccountStatement,
    AccountSummary,
    TransactionRecord,
)

logger = logging.getLogger(__name__)


class AccountProjection:
    """
    Maintains read-model tables for bank account queries.

    Tables managed:
      - account_summary:  One row per account (balance, owner, status)
      - transaction_history: One row per financial transaction

    Each handle_* method processes a specific event type and updates
    the appropriate tables.
    """

    def __init__(self, db_path: str = "read_models.db") -> None:
        self.db_path = db_path

    async def initialize(self) -> None:
        """Create read model tables."""
        async with aiosqlite.connect(self.db_path) as db:
            # Account summary table — one row per account
            await db.execute("""
                CREATE TABLE IF NOT EXISTS account_summary (
                    account_id        TEXT PRIMARY KEY,
                    owner_name        TEXT NOT NULL,
                    balance           REAL NOT NULL DEFAULT 0,
                    is_active         INTEGER NOT NULL DEFAULT 1,
                    total_deposits    INTEGER NOT NULL DEFAULT 0,
                    total_withdrawals INTEGER NOT NULL DEFAULT 0,
                    created_at        TEXT NOT NULL DEFAULT '',
                    last_updated_at   TEXT NOT NULL DEFAULT ''
                )
            """)

            # Transaction history — one row per financial transaction
            await db.execute("""
                CREATE TABLE IF NOT EXISTS transaction_history (
                    transaction_id     TEXT PRIMARY KEY,
                    account_id         TEXT NOT NULL,
                    transaction_type   TEXT NOT NULL,
                    amount             REAL NOT NULL,
                    balance_after      REAL NOT NULL,
                    description        TEXT NOT NULL DEFAULT '',
                    related_account_id TEXT NOT NULL DEFAULT '',
                    transfer_id        TEXT NOT NULL DEFAULT '',
                    timestamp          TEXT NOT NULL DEFAULT ''
                )
            """)

            await db.execute("""
                CREATE INDEX IF NOT EXISTS idx_tx_account
                ON transaction_history (account_id, timestamp)
            """)

            await db.commit()

    # =========================================================================
    # Event Handlers — One per event type
    # =========================================================================
    # Each handler updates the read model tables. These are called by the
    # event bus whenever a matching event is published.
    # =========================================================================

    async def handle_event(self, event: DomainEvent) -> None:
        """
        Main event handler — dispatches to specific handlers.

        This method is subscribed to ALL event types via the event bus.
        It delegates to specific handlers based on event_type.
        """
        handlers = {
            "AccountCreated": self._on_account_created,
            "MoneyDeposited": self._on_money_deposited,
            "MoneyWithdrawn": self._on_money_withdrawn,
            "MoneyTransferredOut": self._on_money_transferred_out,
            "MoneyTransferredIn": self._on_money_transferred_in,
            "AccountClosed": self._on_account_closed,
        }

        handler = handlers.get(event.event_type)
        if handler:
            await handler(event)
            logger.debug(
                f"Projection processed {event.event_type} "
                f"for {event.aggregate_id}"
            )

    async def _on_account_created(self, event: DomainEvent) -> None:
        """Insert a new row in the account summary table."""
        async with aiosqlite.connect(self.db_path) as db:
            await db.execute(
                """
                INSERT OR REPLACE INTO account_summary
                    (account_id, owner_name, balance, is_active,
                     created_at, last_updated_at)
                VALUES (?, ?, ?, 1, ?, ?)
                """,
                (
                    event.aggregate_id,
                    event.data["owner_name"],
                    event.data["initial_balance"],
                    event.timestamp,
                    event.timestamp,
                ),
            )

            # If there's an initial balance, record it as a deposit transaction
            if event.data["initial_balance"] > 0:
                await db.execute(
                    """
                    INSERT OR REPLACE INTO transaction_history
                        (transaction_id, account_id, transaction_type,
                         amount, balance_after, description, timestamp)
                    VALUES (?, ?, 'DEPOSIT', ?, ?, 'Initial deposit', ?)
                    """,
                    (
                        event.event_id,
                        event.aggregate_id,
                        event.data["initial_balance"],
                        event.data["initial_balance"],
                        event.timestamp,
                    ),
                )
                # Update deposit count
                await db.execute(
                    """
                    UPDATE account_summary
                    SET total_deposits = total_deposits + 1
                    WHERE account_id = ?
                    """,
                    (event.aggregate_id,),
                )

            await db.commit()

    async def _on_money_deposited(self, event: DomainEvent) -> None:
        """Update balance and record the deposit transaction."""
        async with aiosqlite.connect(self.db_path) as db:
            # Update balance in summary
            await db.execute(
                """
                UPDATE account_summary
                SET balance = balance + ?,
                    total_deposits = total_deposits + 1,
                    last_updated_at = ?
                WHERE account_id = ?
                """,
                (event.data["amount"], event.timestamp, event.aggregate_id),
            )

            # Get updated balance for the transaction record
            cursor = await db.execute(
                "SELECT balance FROM account_summary WHERE account_id = ?",
                (event.aggregate_id,),
            )
            row = await cursor.fetchone()
            balance_after = row[0] if row else 0

            # Record the transaction
            await db.execute(
                """
                INSERT OR REPLACE INTO transaction_history
                    (transaction_id, account_id, transaction_type,
                     amount, balance_after, description, timestamp)
                VALUES (?, ?, 'DEPOSIT', ?, ?, ?, ?)
                """,
                (
                    event.event_id,
                    event.aggregate_id,
                    event.data["amount"],
                    balance_after,
                    event.data.get("description", ""),
                    event.timestamp,
                ),
            )

            await db.commit()

    async def _on_money_withdrawn(self, event: DomainEvent) -> None:
        """Update balance and record the withdrawal transaction."""
        async with aiosqlite.connect(self.db_path) as db:
            await db.execute(
                """
                UPDATE account_summary
                SET balance = balance - ?,
                    total_withdrawals = total_withdrawals + 1,
                    last_updated_at = ?
                WHERE account_id = ?
                """,
                (event.data["amount"], event.timestamp, event.aggregate_id),
            )

            cursor = await db.execute(
                "SELECT balance FROM account_summary WHERE account_id = ?",
                (event.aggregate_id,),
            )
            row = await cursor.fetchone()
            balance_after = row[0] if row else 0

            await db.execute(
                """
                INSERT OR REPLACE INTO transaction_history
                    (transaction_id, account_id, transaction_type,
                     amount, balance_after, description, timestamp)
                VALUES (?, ?, 'WITHDRAWAL', ?, ?, ?, ?)
                """,
                (
                    event.event_id,
                    event.aggregate_id,
                    event.data["amount"],
                    balance_after,
                    event.data.get("description", ""),
                    event.timestamp,
                ),
            )

            await db.commit()

    async def _on_money_transferred_out(self, event: DomainEvent) -> None:
        """Record the outgoing transfer (debit side)."""
        async with aiosqlite.connect(self.db_path) as db:
            await db.execute(
                """
                UPDATE account_summary
                SET balance = balance - ?,
                    total_withdrawals = total_withdrawals + 1,
                    last_updated_at = ?
                WHERE account_id = ?
                """,
                (event.data["amount"], event.timestamp, event.aggregate_id),
            )

            cursor = await db.execute(
                "SELECT balance FROM account_summary WHERE account_id = ?",
                (event.aggregate_id,),
            )
            row = await cursor.fetchone()
            balance_after = row[0] if row else 0

            await db.execute(
                """
                INSERT OR REPLACE INTO transaction_history
                    (transaction_id, account_id, transaction_type,
                     amount, balance_after, description,
                     related_account_id, transfer_id, timestamp)
                VALUES (?, ?, 'TRANSFER_OUT', ?, ?, ?, ?, ?, ?)
                """,
                (
                    event.event_id,
                    event.aggregate_id,
                    event.data["amount"],
                    balance_after,
                    f"Transfer to {event.data['target_account_id'][:8]}...",
                    event.data["target_account_id"],
                    event.data["transfer_id"],
                    event.timestamp,
                ),
            )

            await db.commit()

    async def _on_money_transferred_in(self, event: DomainEvent) -> None:
        """Record the incoming transfer (credit side)."""
        async with aiosqlite.connect(self.db_path) as db:
            await db.execute(
                """
                UPDATE account_summary
                SET balance = balance + ?,
                    total_deposits = total_deposits + 1,
                    last_updated_at = ?
                WHERE account_id = ?
                """,
                (event.data["amount"], event.timestamp, event.aggregate_id),
            )

            cursor = await db.execute(
                "SELECT balance FROM account_summary WHERE account_id = ?",
                (event.aggregate_id,),
            )
            row = await cursor.fetchone()
            balance_after = row[0] if row else 0

            await db.execute(
                """
                INSERT OR REPLACE INTO transaction_history
                    (transaction_id, account_id, transaction_type,
                     amount, balance_after, description,
                     related_account_id, transfer_id, timestamp)
                VALUES (?, ?, 'TRANSFER_IN', ?, ?, ?, ?, ?, ?)
                """,
                (
                    event.event_id,
                    event.aggregate_id,
                    event.data["amount"],
                    balance_after,
                    f"Transfer from {event.data['source_account_id'][:8]}...",
                    event.data["source_account_id"],
                    event.data["transfer_id"],
                    event.timestamp,
                ),
            )

            await db.commit()

    async def _on_account_closed(self, event: DomainEvent) -> None:
        """Mark the account as inactive in the summary."""
        async with aiosqlite.connect(self.db_path) as db:
            await db.execute(
                """
                UPDATE account_summary
                SET is_active = 0, last_updated_at = ?
                WHERE account_id = ?
                """,
                (event.timestamp, event.aggregate_id),
            )
            await db.commit()

    # =========================================================================
    # Query Methods — Read from the projected tables
    # =========================================================================

    async def get_account_summary(
        self, account_id: str
    ) -> AccountSummary | None:
        """Get the account summary from the read model."""
        async with aiosqlite.connect(self.db_path) as db:
            cursor = await db.execute(
                "SELECT * FROM account_summary WHERE account_id = ?",
                (account_id,),
            )
            row = await cursor.fetchone()
            if not row:
                return None

            return AccountSummary(
                account_id=row[0],
                owner_name=row[1],
                balance=row[2],
                is_active=bool(row[3]),
                total_deposits=row[4],
                total_withdrawals=row[5],
                created_at=row[6],
                last_updated_at=row[7],
            )

    async def get_all_accounts(self) -> list[AccountSummary]:
        """Get all account summaries."""
        async with aiosqlite.connect(self.db_path) as db:
            cursor = await db.execute(
                "SELECT * FROM account_summary ORDER BY created_at DESC"
            )
            rows = await cursor.fetchall()

            return [
                AccountSummary(
                    account_id=row[0],
                    owner_name=row[1],
                    balance=row[2],
                    is_active=bool(row[3]),
                    total_deposits=row[4],
                    total_withdrawals=row[5],
                    created_at=row[6],
                    last_updated_at=row[7],
                )
                for row in rows
            ]

    async def get_transactions(
        self, account_id: str
    ) -> list[TransactionRecord]:
        """Get transaction history for an account."""
        async with aiosqlite.connect(self.db_path) as db:
            cursor = await db.execute(
                """
                SELECT * FROM transaction_history
                WHERE account_id = ?
                ORDER BY timestamp DESC
                """,
                (account_id,),
            )
            rows = await cursor.fetchall()

            return [
                TransactionRecord(
                    transaction_id=row[0],
                    account_id=row[1],
                    transaction_type=row[2],
                    amount=row[3],
                    balance_after=row[4],
                    description=row[5],
                    related_account_id=row[6],
                    transfer_id=row[7],
                    timestamp=row[8],
                )
                for row in rows
            ]

    async def get_statement(
        self, account_id: str
    ) -> AccountStatement | None:
        """Get full account statement (summary + transactions)."""
        summary = await self.get_account_summary(account_id)
        if not summary:
            return None

        transactions = await self.get_transactions(account_id)

        return AccountStatement(
            summary=summary,
            transactions=transactions,
            event_count=summary.total_deposits + summary.total_withdrawals,
        )

    # =========================================================================
    # REBUILD — The Superpower of Event Sourcing
    # =========================================================================

    async def rebuild(self, events: list[DomainEvent]) -> None:
        """
        Rebuild ALL read models from scratch by replaying every event.

        USE CASES:
          1. Bug fix in projection logic → fix code, then rebuild
          2. New read model needed → create handler, then rebuild
          3. Data corruption → just rebuild from the source of truth (events)

        HOW IT WORKS:
          1. Drop all existing read model data (it's derived, not primary)
          2. Replay every event through the projection handlers
          3. Read models are now consistent with the event store

        This is one of the most powerful features of event sourcing. In a
        traditional system, fixing a bug in your "account balance calculation"
        requires a complex data migration. In event sourcing, you just fix
        the projection code and rebuild.

        WARNING: In a large system, rebuilding can take a long time.
        Strategies to speed it up:
          - Batch processing (process events in chunks)
          - Parallel rebuilds (different projections rebuild concurrently)
          - Checkpoint-based rebuilds (track progress, resume on failure)
        """
        async with aiosqlite.connect(self.db_path) as db:
            # Drop existing data
            await db.execute("DELETE FROM account_summary")
            await db.execute("DELETE FROM transaction_history")
            await db.commit()

        # Replay all events through the handlers
        for event in events:
            await self.handle_event(event)

        logger.info(f"Projection rebuilt from {len(events)} events")
