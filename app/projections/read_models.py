"""
=============================================================================
 READ MODELS — The Query Side of CQRS
=============================================================================

Read models are Pydantic schemas that define the structure of data
returned by the QUERY API. They are populated by projections.

CQRS SEPARATION:
  - WRITE side uses: Commands, Aggregates, Events
  - READ side uses:  Read Models, Projections, Query API

The read models are DENORMALIZED and optimized for specific queries.
Unlike normalized database schemas, read models are designed to serve
a particular screen or API response without joins.

This means:
  - One projection might maintain multiple read models
  - The same data might appear in multiple read models (redundancy is OK!)
  - Read models can be destroyed and rebuilt from events at any time
=============================================================================
"""

from __future__ import annotations

from pydantic import BaseModel, Field


class AccountSummary(BaseModel):
    """
    Read model: Account overview for the dashboard.

    This is what you'd show on an account list screen — just the
    essential info at a glance. It's maintained by the AccountProjection.
    """

    account_id: str
    owner_name: str
    balance: float
    is_active: bool
    total_deposits: int = Field(
        default=0, description="Number of deposit transactions"
    )
    total_withdrawals: int = Field(
        default=0, description="Number of withdrawal transactions"
    )
    created_at: str = ""
    last_updated_at: str = ""


class TransactionRecord(BaseModel):
    """
    Read model: A single transaction in the account's history.

    This is a denormalized view — it includes derived fields like
    `running_balance` that would require aggregation in a normalized schema.
    In CQRS, we precompute this during projection to serve queries fast.
    """

    transaction_id: str = Field(
        description="The event_id of the underlying event"
    )
    account_id: str
    transaction_type: str = Field(
        description="DEPOSIT, WITHDRAWAL, TRANSFER_IN, or TRANSFER_OUT"
    )
    amount: float
    balance_after: float = Field(
        description="Running balance after this transaction"
    )
    description: str = ""
    related_account_id: str = Field(
        default="",
        description="The other account in a transfer (if applicable)",
    )
    transfer_id: str = Field(
        default="", description="Links transfer pairs together"
    )
    timestamp: str = ""


class AccountStatement(BaseModel):
    """
    Read model: Full account statement with summary + transactions.

    Combines the account summary with its transaction history.
    This is what you'd show on an account detail/statement page.
    """

    summary: AccountSummary
    transactions: list[TransactionRecord] = Field(default_factory=list)
    event_count: int = Field(
        default=0, description="Total number of events for this aggregate"
    )
