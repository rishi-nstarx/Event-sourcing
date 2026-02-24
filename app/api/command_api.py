"""
=============================================================================
 COMMAND API — The Write Side of CQRS
=============================================================================

This router handles all WRITE operations (state changes). In CQRS, the
command API:
  - Accepts commands from clients (via POST requests)
  - Delegates to command handlers (which load aggregates, validate, etc.)
  - Returns minimal responses (usually just success/created status + ID)

IMPORTANT: The command API does NOT return the current state of the entity.
That's the query API's job. After a successful command, the client should
query the read side to get the updated state.

This separation might seem redundant for simple cases, but it enables:
  - Independent scaling (10x reads vs 1x writes)
  - Different optimization strategies for reads and writes
  - Asynchronous projection updates (eventual consistency)
=============================================================================
"""

from __future__ import annotations

from fastapi import APIRouter, HTTPException, status

from app.core.commands import (
    CloseAccount,
    CreateAccount,
    DepositMoney,
    TransferMoney,
    WithdrawMoney,
)
from app.core.event_store import ConcurrencyError
from app.domain.account import (
    AccountClosedError,
    AccountNotFoundError,
    InsufficientBalanceError,
)
from app.domain.command_handlers import AccountCommandHandler

router = APIRouter(prefix="/commands", tags=["Commands (Write Side)"])

# The command handler is injected at app startup (see main.py)
_handler: AccountCommandHandler | None = None


def set_command_handler(handler: AccountCommandHandler) -> None:
    """
    Inject the command handler at application startup.

    In a production app, you'd use FastAPI's Depends() for dependency
    injection. We use module-level injection for simplicity.
    """
    global _handler
    _handler = handler


def _get_handler() -> AccountCommandHandler:
    """Get the injected command handler (raises if not initialized)."""
    if _handler is None:
        raise RuntimeError(
            "Command handler not initialized. "
            "Make sure set_command_handler() is called at startup."
        )
    return _handler


# =============================================================================
# Command Endpoints
# =============================================================================
# Each endpoint:
#   1. Constructs a Command from the request body
#   2. Passes it to the appropriate command handler method
#   3. Handles domain exceptions and maps them to HTTP status codes
# =============================================================================


@router.post(
    "/create-account",
    status_code=status.HTTP_201_CREATED,
    summary="Create a new bank account",
    response_description="Returns the new account's ID",
)
async def create_account(command: CreateAccount) -> dict:
    """
    Create a new bank account.

    This command:
    1. Creates a new BankAccount aggregate
    2. Stores an AccountCreated event in the event store
    3. Updates the account summary projection

    The returned account_id can be used for all subsequent operations.
    """
    handler = _get_handler()

    try:
        account_id = await handler.handle_create_account(command)
        return {
            "status": "success",
            "account_id": account_id,
            "message": f"Account created for {command.owner_name}",
        }
    except ValueError as e:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST, detail=str(e)
        )


@router.post(
    "/deposit",
    status_code=status.HTTP_200_OK,
    summary="Deposit money into an account",
)
async def deposit_money(command: DepositMoney) -> dict:
    """
    Deposit money into an existing account.

    This command:
    1. Loads the BankAccount aggregate (replaying events)
    2. Validates the operation (account must be active)
    3. Stores a MoneyDeposited event
    4. Updates the account summary and transaction history projections
    """
    handler = _get_handler()

    try:
        await handler.handle_deposit(command)
        return {
            "status": "success",
            "message": f"Deposited ${command.amount:.2f} to account {command.account_id}",
        }
    except AccountNotFoundError as e:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND, detail=str(e)
        )
    except AccountClosedError as e:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST, detail=str(e)
        )
    except ConcurrencyError as e:
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT, detail=str(e)
        )
    except ValueError as e:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST, detail=str(e)
        )


@router.post(
    "/withdraw",
    status_code=status.HTTP_200_OK,
    summary="Withdraw money from an account",
)
async def withdraw_money(command: WithdrawMoney) -> dict:
    """
    Withdraw money from an existing account.

    Business rules enforced:
    - Account must exist and be active
    - Sufficient balance must be available (no overdraft)

    If the balance is insufficient, returns HTTP 400 with details.
    """
    handler = _get_handler()

    try:
        await handler.handle_withdraw(command)
        return {
            "status": "success",
            "message": f"Withdrew ${command.amount:.2f} from account {command.account_id}",
        }
    except AccountNotFoundError as e:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND, detail=str(e)
        )
    except InsufficientBalanceError as e:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST, detail=str(e)
        )
    except AccountClosedError as e:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST, detail=str(e)
        )
    except ConcurrencyError as e:
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT, detail=str(e)
        )


@router.post(
    "/transfer",
    status_code=status.HTTP_200_OK,
    summary="Transfer money between accounts",
)
async def transfer_money(command: TransferMoney) -> dict:
    """
    Transfer money from one account to another.

    This is a cross-aggregate operation involving two accounts:
    1. Debit the source account (MoneyTransferredOut event)
    2. Credit the target account (MoneyTransferredIn event)

    Both events share a transfer_id to link them together.

    Note: In a distributed system, this would use the SAGA pattern
    with compensating events for failure handling.
    """
    handler = _get_handler()

    try:
        transfer_id = await handler.handle_transfer(command)
        return {
            "status": "success",
            "transfer_id": transfer_id,
            "message": (
                f"Transferred ${command.amount:.2f} "
                f"from {command.from_account_id} to {command.to_account_id}"
            ),
        }
    except AccountNotFoundError as e:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND, detail=str(e)
        )
    except InsufficientBalanceError as e:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST, detail=str(e)
        )
    except AccountClosedError as e:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST, detail=str(e)
        )
    except ConcurrencyError as e:
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT, detail=str(e)
        )


@router.post(
    "/close-account",
    status_code=status.HTTP_200_OK,
    summary="Close a bank account",
)
async def close_account(command: CloseAccount) -> dict:
    """
    Close a bank account.

    Business rules:
    - Account must exist and be active
    - Account balance must be zero (withdraw all funds first)

    After closing, no further operations are allowed on the account,
    but the full event history is preserved.
    """
    handler = _get_handler()

    try:
        await handler.handle_close_account(command)
        return {
            "status": "success",
            "message": f"Account {command.account_id} has been closed",
        }
    except AccountNotFoundError as e:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND, detail=str(e)
        )
    except AccountClosedError as e:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST, detail=str(e)
        )
    except ValueError as e:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST, detail=str(e)
        )
    except ConcurrencyError as e:
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT, detail=str(e)
        )
