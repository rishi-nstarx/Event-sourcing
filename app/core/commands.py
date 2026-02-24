"""
=============================================================================
 COMMANDS — Expressing User Intent
=============================================================================

Commands represent the USER'S INTENT to change the system. They are the
"input" to the write side of CQRS.

COMMANDS vs. EVENTS:
  ┌──────────────────────┬──────────────────────────────────────┐
  │     COMMANDS         │     EVENTS                           │
  ├──────────────────────┼──────────────────────────────────────┤
  │ Imperative mood      │ Past tense                           │
  │ "DepositMoney"       │ "MoneyDeposited"                     │
  │ Can be REJECTED      │ Already HAPPENED (fact)              │
  │ Carry user intent    │ Carry what actually changed          │
  │ Processed by handler │ Processed by aggregate + projections │
  │ One handler per cmd  │ Many subscribers per event           │
  └──────────────────────┴──────────────────────────────────────┘

FLOW:
  User Action → API Endpoint → Command → Command Handler
       → Load Aggregate → Validate → Produce Events → Store → Publish

IDEMPOTENCY:
  Each command has a unique `command_id`. The command handler can check
  if a command with the same ID has already been processed, preventing
  duplicate operations. This is crucial in distributed systems where
  network retries can cause the same request to arrive multiple times.

  Example scenario:
    1. User clicks "Transfer $100"
    2. Request is sent, but the response times out
    3. User clicks again → same command_id is sent
    4. Handler detects duplicate → returns the original result
    Without idempotency, the user would be charged $200!
=============================================================================
"""

from __future__ import annotations

import uuid

from pydantic import BaseModel, Field


class Command(BaseModel):
    """
    Base class for all commands.

    Every command has a unique command_id for idempotency tracking.
    If not provided, one is generated automatically.
    """

    command_id: str = Field(
        default_factory=lambda: str(uuid.uuid4()),
        description="Unique command ID for idempotency. If the same command_id "
        "is received twice, the second is ignored.",
    )


# =============================================================================
# Domain Commands — Bank Account Operations
# =============================================================================


class CreateAccount(Command):
    """
    Command to create a new bank account.

    This is the only command that creates a new aggregate. All other
    commands operate on an existing aggregate identified by account_id.
    """

    owner_name: str = Field(
        ..., description="Full name of the account owner", min_length=1
    )
    initial_balance: float = Field(
        default=0.0,
        description="Optional opening balance (must be ≥ 0)",
        ge=0.0,
    )


class DepositMoney(Command):
    """Command to deposit money into an existing account."""

    account_id: str = Field(..., description="Target account ID")
    amount: float = Field(
        ..., description="Amount to deposit (must be > 0)", gt=0.0
    )
    description: str = Field(
        default="", description="Optional description for the transaction"
    )


class WithdrawMoney(Command):
    """
    Command to withdraw money from an existing account.

    The aggregate will REJECT this command if:
      - The account doesn't exist
      - The account is closed
      - Insufficient balance (balance < amount)
    """

    account_id: str = Field(..., description="Source account ID")
    amount: float = Field(
        ..., description="Amount to withdraw (must be > 0)", gt=0.0
    )
    description: str = Field(
        default="", description="Optional description for the transaction"
    )


class TransferMoney(Command):
    """
    Command to transfer money between two accounts.

    This is the most complex command because it involves TWO aggregates.
    The command handler orchestrates a simple saga:
      1. Withdraw from source (produces MoneyTransferredOut event)
      2. Deposit to target (produces MoneyTransferredIn event)

    DISTRIBUTED TRANSACTIONS:
    In a real distributed system, step 2 could fail after step 1 succeeds,
    leaving the system in an inconsistent state. Solutions include:
      - SAGA pattern with compensating events
      - Two-phase commit
      - Outbox pattern

    For learning, we keep it simple with a sequential approach within
    the same process.
    """

    from_account_id: str = Field(..., description="Source account ID")
    to_account_id: str = Field(..., description="Target account ID")
    amount: float = Field(
        ..., description="Amount to transfer (must be > 0)", gt=0.0
    )


class CloseAccount(Command):
    """
    Command to close a bank account.

    The aggregate will REJECT this if:
      - The account doesn't exist
      - The account is already closed
      - The account has a non-zero balance
    """

    account_id: str = Field(..., description="Account ID to close")
    reason: str = Field(
        default="", description="Optional reason for closing the account"
    )
