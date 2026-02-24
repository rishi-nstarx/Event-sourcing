"""
=============================================================================
 COMMAND HANDLERS — Orchestrating the Write Side
=============================================================================

Command handlers are the ORCHESTRATORS of the write side. They connect
everything together:

  API → Command → [Command Handler] → Aggregate → Event Store → Event Bus

A command handler's responsibilities:
  1. Load the aggregate from the event store (replaying events)
  2. Execute the command on the aggregate (which validates & produces events)
  3. Persist new events to the event store (with optimistic concurrency)
  4. Publish new events to the event bus (for projections)
  5. Optionally take a snapshot for performance

IMPORTANT DESIGN DECISIONS:
  - One handler per aggregate type (not per command type)
  - The handler does NOT contain business logic — that's the aggregate's job
  - The handler IS responsible for infrastructure concerns:
    loading, saving, publishing, snapshotting
=============================================================================
"""

from __future__ import annotations

import logging
import uuid

from app.core.commands import (
    CloseAccount,
    CreateAccount,
    DepositMoney,
    TransferMoney,
    WithdrawMoney,
)
from app.core.event_bus import EventBus
from app.core.event_store import EventStore
from app.core.snapshot_store import SnapshotStore
from app.domain.account import AccountNotFoundError, BankAccount

logger = logging.getLogger(__name__)


class AccountCommandHandler:
    """
    Handles all commands related to the BankAccount aggregate.

    LOADING AN AGGREGATE (with snapshot optimization):
      1. Check the snapshot store for the latest snapshot.
      2. If snapshot exists: restore aggregate from snapshot, then load
         only events AFTER the snapshot version.
      3. If no snapshot: load ALL events and replay from scratch.
      4. Either way, the aggregate is now at the latest version.

    SAVING EVENTS:
      1. Get uncommitted events from the aggregate.
      2. Append to event store with optimistic concurrency check.
      3. Publish events to the event bus (for projections).
      4. Check if a new snapshot should be taken.
    """

    def __init__(
        self,
        event_store: EventStore,
        event_bus: EventBus,
        snapshot_store: SnapshotStore,
    ) -> None:
        self.event_store = event_store
        self.event_bus = event_bus
        self.snapshot_store = snapshot_store

    # =========================================================================
    # Aggregate Loading — The Heart of Event Sourcing Reads
    # =========================================================================

    async def _load_aggregate(self, aggregate_id: str) -> BankAccount:
        """
        Load a BankAccount aggregate from the event store.

        FLOW WITH SNAPSHOTS:
          1. Check snapshot store → found snapshot at version 100
          2. Restore aggregate from snapshot (instant, no event replay)
          3. Load events from event store WHERE version > 100
          4. Apply those events to bring the aggregate up to date

        FLOW WITHOUT SNAPSHOTS:
          1. Check snapshot store → no snapshot found
          2. Create empty aggregate
          3. Load ALL events from event store
          4. Apply all events to rebuild current state

        PERFORMANCE COMPARISON (for an account with 10,000 events):
          Without snapshots: replay 10,000 events
          With snapshot at v9,950: restore snapshot + replay 50 events
        """
        snapshot_version = 0

        # Step 1: Try to load from snapshot
        snapshot = await self.snapshot_store.get_latest_snapshot(aggregate_id)
        if snapshot:
            snapshot_version, state = snapshot
            account = BankAccount.from_snapshot(state)
            logger.info(
                f"Loaded snapshot for {aggregate_id} at version {snapshot_version}"
            )
        else:
            account = BankAccount()

        # Step 2: Load events after the snapshot (or all events if no snapshot)
        events = await self.event_store.get_events(
            aggregate_id, after_version=snapshot_version
        )

        # Step 3: Replay events to bring aggregate to current state
        if events:
            account.load_from_history(events)
            logger.info(
                f"Replayed {len(events)} events for {aggregate_id}, "
                f"now at version {account.version}"
            )

        # If no snapshot and no events, the aggregate doesn't exist
        if not snapshot and not events:
            raise AccountNotFoundError(
                f"Account {aggregate_id} not found in event store"
            )

        return account

    async def _save_aggregate(
        self,
        account: BankAccount,
        original_version: int,
    ) -> None:
        """
        Persist uncommitted events and publish them.

        Args:
            account:          The aggregate with uncommitted events
            original_version: The version BEFORE the command was executed
                              (used for optimistic concurrency check)
        """
        events = account.uncommitted_events
        if not events:
            return

        # Step 1: Persist events to the event store
        persisted = await self.event_store.append(
            aggregate_id=account.id,
            events=events,
            expected_version=original_version,
        )

        # Step 2: Publish events to the event bus (for projections)
        await self.event_bus.publish_many(persisted)

        # Step 3: Check if we should take a snapshot
        # We compare the aggregate's current version against the snapshot version
        snapshot = await self.snapshot_store.get_latest_snapshot(account.id)
        snapshot_version = snapshot[0] if snapshot else 0

        if self.snapshot_store.should_take_snapshot(
            account.version, snapshot_version
        ):
            await self.snapshot_store.save_snapshot(
                aggregate_id=account.id,
                aggregate_type="BankAccount",
                version=account.version,
                state=account.to_snapshot(),
            )
            logger.info(
                f"Snapshot taken for {account.id} at version {account.version}"
            )

        # Step 4: Clear uncommitted events
        account.clear_uncommitted_events()

    # =========================================================================
    # Command Handlers — One method per command type
    # =========================================================================

    async def handle_create_account(self, command: CreateAccount) -> str:
        """
        Handle the CreateAccount command.

        Unlike other handlers, this one doesn't load an existing aggregate.
        Instead, it creates a NEW aggregate and saves its first event.

        Returns:
            The new account's ID
        """
        # Create the aggregate (produces AccountCreated event internally)
        account = BankAccount.create(
            owner_name=command.owner_name,
            initial_balance=command.initial_balance,
        )

        # Save with expected_version=0 (new aggregate, no prior events)
        await self._save_aggregate(account, original_version=0)

        logger.info(
            f"Account created: {account.id} for {command.owner_name}"
        )
        return account.id

    async def handle_deposit(self, command: DepositMoney) -> None:
        """
        Handle the DepositMoney command.

        Standard flow: load → execute → save
        """
        # Load the aggregate (replay events to rebuild state)
        account = await self._load_aggregate(command.account_id)
        original_version = account.version

        # Execute the command on the aggregate (validates & produces events)
        account.deposit(
            amount=command.amount,
            description=command.description,
        )

        # Persist the new events
        await self._save_aggregate(account, original_version)

        logger.info(
            f"Deposited ${command.amount:.2f} to {command.account_id}"
        )

    async def handle_withdraw(self, command: WithdrawMoney) -> None:
        """
        Handle the WithdrawMoney command.

        If the balance is insufficient, the aggregate will raise
        InsufficientBalanceError, which propagates to the API layer.
        """
        account = await self._load_aggregate(command.account_id)
        original_version = account.version

        # This will raise InsufficientBalanceError if balance is too low
        account.withdraw(
            amount=command.amount,
            description=command.description,
        )

        await self._save_aggregate(account, original_version)

        logger.info(
            f"Withdrew ${command.amount:.2f} from {command.account_id}"
        )

    async def handle_transfer(self, command: TransferMoney) -> str:
        """
        Handle the TransferMoney command.

        CROSS-AGGREGATE OPERATION:
        This is the most complex handler because it modifies TWO aggregates.

        In a real distributed system, you'd use a SAGA pattern:
          1. DebitSourceAccount (if fails → done, nothing to undo)
          2. CreditTargetAccount (if fails → compensate by crediting source back)

        For learning, we handle both in sequence within the same handler.
        In production with separate microservices, each step would be a
        separate command with compensation logic.

        Returns:
            The transfer's unique ID (linking source and target events)
        """
        transfer_id = str(uuid.uuid4())

        # Step 1: Load and debit the source account
        source = await self._load_aggregate(command.from_account_id)
        source_version = source.version

        source.transfer_out(
            amount=command.amount,
            target_account_id=command.to_account_id,
            transfer_id=transfer_id,
        )
        await self._save_aggregate(source, source_version)

        # Step 2: Load and credit the target account
        try:
            target = await self._load_aggregate(command.to_account_id)
            target_version = target.version

            target.transfer_in(
                amount=command.amount,
                source_account_id=command.from_account_id,
                transfer_id=transfer_id,
            )
            await self._save_aggregate(target, target_version)

        except Exception as e:
            # In production, you'd emit a compensating event here
            # to reverse the source account debit
            logger.error(
                f"Transfer {transfer_id} failed on target account: {e}. "
                f"In production, a compensating event would be emitted."
            )
            raise

        logger.info(
            f"Transfer {transfer_id}: ${command.amount:.2f} "
            f"from {command.from_account_id} to {command.to_account_id}"
        )
        return transfer_id

    async def handle_close_account(self, command: CloseAccount) -> None:
        """Handle the CloseAccount command."""
        account = await self._load_aggregate(command.account_id)
        original_version = account.version

        account.close(reason=command.reason)

        await self._save_aggregate(account, original_version)

        logger.info(f"Account closed: {command.account_id}")
