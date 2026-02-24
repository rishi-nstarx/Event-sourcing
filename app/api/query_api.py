"""
=============================================================================
 QUERY API — The Read Side of CQRS
=============================================================================

This router handles all READ operations. In CQRS, the query API:
  - Reads from PROJECTIONS (read models), NOT from the event store directly
  - Returns denormalized, query-optimized data
  - Is independently scalable from the write side

WHY SEPARATE READ AND WRITE APIs?
  1. Different data shapes: Commands accept intent, queries return views
  2. Different scaling needs: Reads often outnumber writes 100:1
  3. Different consistency needs: Reads can be eventually consistent
  4. Different optimization: Read models are denormalized for speed

EVENTUAL CONSISTENCY:
  There's a tiny delay between when a command is processed (event stored)
  and when the projection updates the read model. In this app, it's
  near-instant because everything is in-process. In distributed systems,
  it could be seconds.

EDUCATIONAL ENDPOINT:
  GET /accounts/{id}/events returns the RAW EVENT STREAM for an aggregate.
  This lets you inspect exactly what events were stored, which is invaluable
  for learning and debugging event sourcing.
=============================================================================
"""

from __future__ import annotations

from fastapi import APIRouter, HTTPException, status

from app.core.event_store import EventStore
from app.projections.projections import AccountProjection
from app.projections.read_models import (
    AccountStatement,
    AccountSummary,
    TransactionRecord,
)

router = APIRouter(prefix="/queries", tags=["Queries (Read Side)"])

# Injected at startup (see main.py)
_projection: AccountProjection | None = None
_event_store: EventStore | None = None


def set_dependencies(
    projection: AccountProjection, event_store: EventStore
) -> None:
    """Inject dependencies at application startup."""
    global _projection, _event_store
    _projection = projection
    _event_store = event_store


def _get_projection() -> AccountProjection:
    if _projection is None:
        raise RuntimeError("Projection not initialized")
    return _projection


def _get_event_store() -> EventStore:
    if _event_store is None:
        raise RuntimeError("Event store not initialized")
    return _event_store


# =============================================================================
# Query Endpoints
# =============================================================================


@router.get(
    "/accounts",
    response_model=list[AccountSummary],
    summary="List all accounts",
)
async def list_accounts() -> list[AccountSummary]:
    """
    Get a list of all bank accounts.

    This reads from the account_summary PROJECTION (read model), not
    from the event store. The data is denormalized and optimized for
    this specific query.
    """
    projection = _get_projection()
    return await projection.get_all_accounts()


@router.get(
    "/accounts/{account_id}",
    response_model=AccountSummary,
    summary="Get account summary",
)
async def get_account(account_id: str) -> AccountSummary:
    """
    Get the summary for a specific account.

    Returns the current balance, owner name, status, and transaction
    counts — all pre-computed by the projection.
    """
    projection = _get_projection()
    summary = await projection.get_account_summary(account_id)

    if summary is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Account {account_id} not found",
        )

    return summary


@router.get(
    "/accounts/{account_id}/transactions",
    response_model=list[TransactionRecord],
    summary="Get transaction history",
)
async def get_transactions(account_id: str) -> list[TransactionRecord]:
    """
    Get the transaction history for an account.

    Each transaction includes:
    - Type (DEPOSIT, WITHDRAWAL, TRANSFER_IN, TRANSFER_OUT)
    - Amount
    - Running balance after the transaction
    - Timestamp
    - Related account (for transfers)

    This data is maintained by the projection in real-time as events
    are processed.
    """
    projection = _get_projection()

    # Verify account exists
    summary = await projection.get_account_summary(account_id)
    if summary is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Account {account_id} not found",
        )

    return await projection.get_transactions(account_id)


@router.get(
    "/accounts/{account_id}/statement",
    response_model=AccountStatement,
    summary="Get full account statement",
)
async def get_statement(account_id: str) -> AccountStatement:
    """
    Get a full account statement including summary and all transactions.

    This is a composite read model that combines the account summary
    with its complete transaction history.
    """
    projection = _get_projection()
    statement = await projection.get_statement(account_id)

    if statement is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Account {account_id} not found",
        )

    return statement


@router.get(
    "/accounts/{account_id}/events",
    summary="View raw event stream (educational)",
    response_description="The raw events from the event store for this aggregate",
)
async def get_events(account_id: str) -> dict:
    """
    ⚡ EDUCATIONAL ENDPOINT ⚡

    Returns the RAW EVENT STREAM for an account, directly from the event store.

    This endpoint lets you see:
    - Every event that was ever stored for this aggregate
    - The exact data payload of each event
    - The version sequence (1, 2, 3, ...)
    - The timestamps showing when each event occurred

    In a production system, the raw event stream is typically NOT exposed
    via API. Read models (projections) are the intended way to query data.
    This endpoint exists purely for learning and debugging.

    TRY THIS:
    1. Create an account
    2. Make some deposits and withdrawals
    3. Call this endpoint to see the full event history
    4. Compare it with the account summary and transactions
    """
    event_store = _get_event_store()
    events = await event_store.get_events(account_id)

    if not events:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"No events found for account {account_id}",
        )

    return {
        "aggregate_id": account_id,
        "event_count": len(events),
        "current_version": events[-1].version if events else 0,
        "events": [event.model_dump() for event in events],
    }


# =============================================================================
# Admin Endpoints
# =============================================================================


@router.post(
    "/admin/rebuild-projections",
    summary="Rebuild all projections from events",
    response_description="Status of the rebuild operation",
)
async def rebuild_projections() -> dict:
    """
    ⚡ REBUILD PROJECTIONS ⚡

    This endpoint demonstrates one of event sourcing's superpowers:
    the ability to REBUILD all read models from scratch.

    When you call this endpoint:
    1. All read model data is DELETED
    2. Every event in the event store is replayed through the projections
    3. Read models are rebuilt from the ground up

    USE CASES:
    - A bug in projection logic was fixed → rebuild to apply the fix
    - A new projection was added → rebuild to populate it with all data
    - Read model data got corrupted → rebuild from the source of truth

    NOTE: In a large system with millions of events, this could take minutes
    or hours. You'd use background jobs with progress tracking.
    """
    event_store = _get_event_store()
    projection = _get_projection()

    # Load ALL events from the event store
    all_events = await event_store.get_all_events()

    # Rebuild the projections
    await projection.rebuild(all_events)

    return {
        "status": "success",
        "events_replayed": len(all_events),
        "message": "All projections have been rebuilt from the event store",
    }
