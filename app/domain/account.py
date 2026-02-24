"""
=============================================================================
 BANK ACCOUNT AGGREGATE — Domain Logic in Event Sourcing
=============================================================================

This is where the BUSINESS RULES live. The aggregate:
  1. Receives commands (deposit, withdraw, transfer, etc.)
  2. Validates business rules (sufficient balance? account active?)
  3. Produces events if the command is valid
  4. Rejects the command with an exception if rules are violated

STATE IS DERIVED FROM EVENTS:
  The aggregate NEVER stores its state in a database row. Instead:
    balance = sum of all deposits - sum of all withdrawals
    owner   = from the AccountCreated event
    active  = True until AccountClosed event is applied

  This means you can always rebuild any account's state by replaying
  its events from the event store.

SEPARATION OF CONCERNS:
  - _apply_event():  Pure state mutation (no validation, no side effects)
  - Command methods: Validation first, then produce events via _raise_event()

  This separation ensures that event replay works correctly — when we
  replay events, we call _apply_event() directly (no validation needed,
  because events represent things that already happened).
=============================================================================
"""

from __future__ import annotations

import uuid
from typing import Any

from app.core.aggregate import Aggregate
from app.core.events import (
    DomainEvent,
    account_closed,
    account_created,
    money_deposited,
    money_transferred_in,
    money_transferred_out,
    money_withdrawn,
)


class BankAccount(Aggregate):
    """
    The BankAccount aggregate — the core domain object.

    Internal State (rebuilt from events):
      - id:        Account identifier
      - owner_name: Account holder's name
      - balance:   Current balance (computed from deposit/withdrawal events)
      - is_active: Whether the account is open for transactions

    Business Rules:
      - Balance cannot go below zero (no overdraft)
      - Cannot transact on a closed account
      - Cannot close an account with remaining balance
      - Deposit and withdrawal amounts must be positive
    """

    def __init__(self) -> None:
        super().__init__()
        self.owner_name: str = ""
        self.balance: float = 0.0
        self.is_active: bool = False

    # =========================================================================
    # COMMAND METHODS — Validate business rules and produce events
    # =========================================================================
    # These methods are the "entry points" for changing the aggregate.
    # Each one follows the same pattern:
    #   1. Check preconditions (raise exceptions if invalid)
    #   2. Create a domain event
    #   3. Call self._raise_event(event)
    #      → This applies the event (updating state) AND queues it for persistence
    # =========================================================================

    @classmethod
    def create(
        cls,
        owner_name: str,
        initial_balance: float = 0.0,
    ) -> "BankAccount":
        """
        Factory method to create a new bank account.

        WHY A FACTORY METHOD?
        Because account creation IS an event. We don't just set fields —
        we produce an AccountCreated event that captures the full intent.
        Future replays of this event will reconstruct the account.

        Args:
            owner_name:      Name of the account holder
            initial_balance: Opening balance (≥ 0)

        Returns:
            A new BankAccount aggregate with one uncommitted event
        """
        if initial_balance < 0:
            raise ValueError("Initial balance cannot be negative")

        account = cls()
        account_id = str(uuid.uuid4())

        # Produce the creation event
        event = account_created(
            aggregate_id=account_id,
            owner_name=owner_name,
            initial_balance=initial_balance,
        )
        account._raise_event(event)  # Apply + queue for persistence
        return account

    def deposit(self, amount: float, description: str = "") -> None:
        """
        Deposit money into the account.

        Validations:
          - Account must be active
          - Amount must be positive
        """
        self._ensure_active()

        if amount <= 0:
            raise ValueError("Deposit amount must be positive")

        event = money_deposited(
            aggregate_id=self.id,
            amount=amount,
            description=description,
        )
        self._raise_event(event)

    def withdraw(self, amount: float, description: str = "") -> None:
        """
        Withdraw money from the account.

        Validations:
          - Account must be active
          - Amount must be positive
          - Sufficient balance must exist

        BUSINESS RULE: No overdraft allowed.
        This is a critical invariant that the aggregate enforces. If this
        check were done at the database level, concurrent withdrawals could
        both pass the check. By enforcing it in the aggregate with optimistic
        concurrency, we guarantee correctness.
        """
        self._ensure_active()

        if amount <= 0:
            raise ValueError("Withdrawal amount must be positive")

        if self.balance < amount:
            raise InsufficientBalanceError(
                f"Cannot withdraw ${amount:.2f}: "
                f"current balance is ${self.balance:.2f}"
            )

        event = money_withdrawn(
            aggregate_id=self.id,
            amount=amount,
            description=description,
        )
        self._raise_event(event)

    def transfer_out(
        self,
        amount: float,
        target_account_id: str,
        transfer_id: str,
    ) -> None:
        """
        Initiate the sending side of a transfer (debit).

        This only handles the SOURCE account. The command handler is
        responsible for also crediting the target account.
        """
        self._ensure_active()

        if amount <= 0:
            raise ValueError("Transfer amount must be positive")

        if self.balance < amount:
            raise InsufficientBalanceError(
                f"Cannot transfer ${amount:.2f}: "
                f"current balance is ${self.balance:.2f}"
            )

        event = money_transferred_out(
            aggregate_id=self.id,
            amount=amount,
            target_account_id=target_account_id,
            transfer_id=transfer_id,
        )
        self._raise_event(event)

    def transfer_in(
        self,
        amount: float,
        source_account_id: str,
        transfer_id: str,
    ) -> None:
        """
        Complete the receiving side of a transfer (credit).
        """
        self._ensure_active()

        event = money_transferred_in(
            aggregate_id=self.id,
            amount=amount,
            source_account_id=source_account_id,
            transfer_id=transfer_id,
        )
        self._raise_event(event)

    def close(self, reason: str = "") -> None:
        """
        Close the account.

        BUSINESS RULE: Cannot close an account with remaining balance.
        The user must withdraw all funds first.
        """
        self._ensure_active()

        if self.balance != 0:
            raise ValueError(
                f"Cannot close account with balance ${self.balance:.2f}. "
                f"Please withdraw all funds first."
            )

        event = account_closed(aggregate_id=self.id, reason=reason)
        self._raise_event(event)

    # =========================================================================
    # EVENT APPLICATION — Pure state mutation (no validation!)
    # =========================================================================
    # These methods define HOW the aggregate's state changes in response to
    # each event type. They are called both during:
    #   1. Historical replay (loading from event store)
    #   2. New event application (from command methods via _raise_event)
    #
    # CRITICAL: No validation here! Events are historical facts. If an
    # AccountCreated event exists, the account WAS created — no checks needed.
    # =========================================================================

    def _apply_event(self, event: DomainEvent) -> None:
        """
        Dispatch event to the appropriate handler method.

        This pattern (matching on event_type string) is simple and explicit.
        In a larger system, you might use a decorator-based dispatch or
        a registry pattern.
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
            handler(event)

    def _on_account_created(self, event: DomainEvent) -> None:
        """Apply AccountCreated: initialize all fields."""
        self.id = event.aggregate_id
        self.owner_name = event.data["owner_name"]
        self.balance = event.data["initial_balance"]
        self.is_active = True

    def _on_money_deposited(self, event: DomainEvent) -> None:
        """Apply MoneyDeposited: increase balance."""
        self.balance += event.data["amount"]

    def _on_money_withdrawn(self, event: DomainEvent) -> None:
        """Apply MoneyWithdrawn: decrease balance."""
        self.balance -= event.data["amount"]

    def _on_money_transferred_out(self, event: DomainEvent) -> None:
        """Apply MoneyTransferredOut: decrease balance (debit)."""
        self.balance -= event.data["amount"]

    def _on_money_transferred_in(self, event: DomainEvent) -> None:
        """Apply MoneyTransferredIn: increase balance (credit)."""
        self.balance += event.data["amount"]

    def _on_account_closed(self, event: DomainEvent) -> None:
        """Apply AccountClosed: mark account as inactive."""
        self.is_active = False

    # =========================================================================
    # SNAPSHOT SUPPORT — Serialize/deserialize aggregate state
    # =========================================================================

    def to_snapshot(self) -> dict[str, Any]:
        """
        Serialize the BankAccount's full state to a dictionary.

        This dictionary is stored as JSON in the snapshot store.
        It must contain everything needed to restore the aggregate
        WITHOUT replaying any events.
        """
        return {
            "id": self.id,
            "version": self.version,
            "owner_name": self.owner_name,
            "balance": self.balance,
            "is_active": self.is_active,
        }

    @classmethod
    def from_snapshot(cls, state: dict[str, Any]) -> "BankAccount":
        """
        Rebuild a BankAccount from a snapshot dictionary.

        After this, we only need to replay events AFTER the snapshot
        version to bring the aggregate fully up to date.
        """
        account = cls()
        account.id = state["id"]
        account.version = state["version"]
        account.owner_name = state["owner_name"]
        account.balance = state["balance"]
        account.is_active = state["is_active"]
        return account

    # =========================================================================
    # HELPERS
    # =========================================================================

    def _ensure_active(self) -> None:
        """Guard method: raise if the account is closed."""
        if not self.is_active:
            raise AccountClosedError(
                f"Account {self.id} is closed. No further operations allowed."
            )


# =============================================================================
# Domain Exceptions
# =============================================================================


class InsufficientBalanceError(Exception):
    """Raised when a withdrawal/transfer exceeds the available balance."""

    pass


class AccountClosedError(Exception):
    """Raised when an operation is attempted on a closed account."""

    pass


class AccountNotFoundError(Exception):
    """Raised when an aggregate cannot be found in the event store."""

    pass
