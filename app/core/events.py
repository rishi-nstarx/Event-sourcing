"""
=============================================================================
 DOMAIN EVENTS — The Heart of Event Sourcing
=============================================================================

In event sourcing, EVENTS are the single source of truth. Instead of storing
the *current state* of an entity, we store every *change* that ever happened
to it, as an immutable sequence of events.

KEY CONCEPTS:
  1. Events are IMMUTABLE — once stored, they never change.
  2. Events are PAST-TENSE — they describe something that *already happened*.
     e.g., "AccountCreated", not "CreateAccount" (that would be a command).
  3. Events carry all the data needed to reconstruct the state change.
  4. Each event has a VERSION number within its aggregate's stream, enabling
     optimistic concurrency control.

WHY EVENTS INSTEAD OF CURRENT STATE?
  - Full audit trail for free
  - Time-travel debugging (replay to any point)
  - Build multiple "views" (projections) of the same data
  - Easier to reason about "what happened" vs. "what is"
=============================================================================
"""

from __future__ import annotations

import uuid
from datetime import datetime, timezone
from typing import Any

from pydantic import BaseModel, Field


# =============================================================================
# Base Event Class
# =============================================================================
# Every domain event in the system extends this base class.
# The base class provides the "envelope" metadata, while subclasses provide
# domain-specific data in the `data` dict.
# =============================================================================

class DomainEvent(BaseModel):
    """
    Base class for all domain events.

    Think of this as an "envelope" that wraps every event with metadata:
      - event_id:     Unique identifier for this specific event occurrence
      - event_type:   A human-readable string like "AccountCreated"
      - aggregate_id: Which aggregate (e.g., which bank account) this belongs to
      - aggregate_type: The type of aggregate (e.g., "BankAccount")
      - version:      Sequential version within the aggregate's event stream
      - timestamp:    When the event was created (UTC)
      - data:         The actual event payload (domain-specific)

    IMMUTABILITY: Pydantic's frozen=True ensures events can't be modified
    after creation. This is critical — events represent historical facts.
    """

    model_config = {"frozen": True}  # Makes the event immutable

    event_id: str = Field(default_factory=lambda: str(uuid.uuid4()))
    event_type: str
    aggregate_id: str
    aggregate_type: str = "BankAccount"
    version: int = 0  # Set by the EventStore when appending
    timestamp: str = Field(
        default_factory=lambda: datetime.now(timezone.utc).isoformat()
    )
    data: dict[str, Any] = Field(default_factory=dict)


# =============================================================================
# Domain-Specific Events
# =============================================================================
# Each factory function creates a DomainEvent with:
#   - A descriptive `event_type` string
#   - A `data` dict containing only the relevant fields
#
# WHY FACTORY FUNCTIONS instead of subclasses?
#   In a real system you might use subclasses. Here we use factory functions
#   to keep things simple and show that events are just data — the event_type
#   string is what differentiates them, making serialization/deserialization
#   trivial. This is a common pattern in event-sourced systems.
# =============================================================================


def account_created(
    aggregate_id: str,
    owner_name: str,
    initial_balance: float = 0.0,
) -> DomainEvent:
    """
    Emitted when a new bank account is opened.

    This is the very first event in any account's event stream. An account
    doesn't "exist" until this event is stored.
    """
    return DomainEvent(
        event_type="AccountCreated",
        aggregate_id=aggregate_id,
        data={
            "owner_name": owner_name,
            "initial_balance": initial_balance,
        },
    )


def money_deposited(
    aggregate_id: str,
    amount: float,
    description: str = "",
) -> DomainEvent:
    """
    Emitted when money is deposited into an account.

    Note: We store the AMOUNT deposited, not the new balance.
    The balance is derived by replaying events — that's the whole point!
    """
    return DomainEvent(
        event_type="MoneyDeposited",
        aggregate_id=aggregate_id,
        data={
            "amount": amount,
            "description": description,
        },
    )


def money_withdrawn(
    aggregate_id: str,
    amount: float,
    description: str = "",
) -> DomainEvent:
    """
    Emitted when money is withdrawn from an account.

    The aggregate MUST validate that sufficient balance exists BEFORE
    this event is created. Events represent facts — if this event exists,
    the withdrawal definitely happened.
    """
    return DomainEvent(
        event_type="MoneyWithdrawn",
        aggregate_id=aggregate_id,
        data={
            "amount": amount,
            "description": description,
        },
    )


def money_transferred_out(
    aggregate_id: str,
    amount: float,
    target_account_id: str,
    transfer_id: str,
) -> DomainEvent:
    """
    Emitted on the SOURCE account when a transfer is initiated.

    CROSS-AGGREGATE TRANSACTIONS:
    Transfers involve two aggregates (source and target accounts).
    In event sourcing, we handle this with a SAGA / PROCESS MANAGER pattern:
      1. MoneyTransferredOut on source account (debit)
      2. MoneyTransferredIn on target account (credit)
    The transfer_id links both events together.
    """
    return DomainEvent(
        event_type="MoneyTransferredOut",
        aggregate_id=aggregate_id,
        data={
            "amount": amount,
            "target_account_id": target_account_id,
            "transfer_id": transfer_id,
        },
    )


def money_transferred_in(
    aggregate_id: str,
    amount: float,
    source_account_id: str,
    transfer_id: str,
) -> DomainEvent:
    """
    Emitted on the TARGET account when a transfer completes.

    See money_transferred_out for the full transfer pattern explanation.
    """
    return DomainEvent(
        event_type="MoneyTransferredIn",
        aggregate_id=aggregate_id,
        data={
            "amount": amount,
            "source_account_id": source_account_id,
            "transfer_id": transfer_id,
        },
    )


def account_closed(aggregate_id: str, reason: str = "") -> DomainEvent:
    """
    Emitted when an account is closed.

    After this event, no further operations are allowed on the account.
    The account's history is preserved (events are never deleted!),
    but the aggregate will reject any new commands.
    """
    return DomainEvent(
        event_type="AccountClosed",
        aggregate_id=aggregate_id,
        data={"reason": reason},
    )
