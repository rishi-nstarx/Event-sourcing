"""
=============================================================================
 MAIN APPLICATION — Wiring Everything Together
=============================================================================

This is the entry point that creates the FastAPI application and wires
together all the event sourcing components:

  ┌─────────────────────────────────────────────────────────────┐
  │                    FastAPI Application                       │
  │                                                             │
  │  Startup:                                                   │
  │    1. Initialize Event Store (SQLite)                       │
  │    2. Initialize Snapshot Store (SQLite)                    │
  │    3. Initialize Projections (SQLite read models)           │
  │    4. Create Event Bus & subscribe projections              │
  │    5. Create Command Handler (with store + bus + snapshots) │
  │    6. Mount Command & Query API routers                     │
  │                                                             │
  │  Runtime:                                                   │
  │    POST /commands/*  → Command API → Command Handler        │
  │    GET  /queries/*   → Query API   → Projections            │
  └─────────────────────────────────────────────────────────────┘

RUNNING THE APP:
  uvicorn app.main:app --reload --port 8000

  Then visit: http://localhost:8000/docs for interactive Swagger UI
=============================================================================
"""

from __future__ import annotations

import logging
from contextlib import asynccontextmanager

from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware

from app.api import command_api, query_api
from app.core.event_bus import EventBus
from app.core.event_store import EventStore
from app.core.snapshot_store import SnapshotStore
from app.domain.command_handlers import AccountCommandHandler
from app.projections.projections import AccountProjection

# Configure logging to see event sourcing activity
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(name)-30s | %(levelname)-7s | %(message)s",
    datefmt="%H:%M:%S",
)
logger = logging.getLogger(__name__)

# =============================================================================
# Database paths — using SQLite files in the project directory
# In production, you'd use PostgreSQL or a dedicated event store database
# =============================================================================
EVENT_STORE_DB = "event_store.db"
READ_MODEL_DB = "read_models.db"


@asynccontextmanager
async def lifespan(app: FastAPI):
    """
    Application lifespan handler — initializes all components at startup.

    FastAPI's lifespan context manager replaces the deprecated @app.on_event
    decorators. It runs setup code before the app starts accepting requests
    and cleanup code after shutdown.

    WIRING ORDER MATTERS:
      1. Storage layers first (event store, snapshot store, projections)
      2. Event bus + subscriptions (connecting write side to read side)
      3. Command handler (orchestrates everything)
      4. API routers get their dependencies injected
    """
    logger.info("=" * 60)
    logger.info("  EVENT SOURCING APPLICATION — STARTING UP")
    logger.info("=" * 60)

    # ─────────────────────────────────────────────────────────────
    # Step 1: Initialize storage layers
    # ─────────────────────────────────────────────────────────────
    event_store = EventStore(db_path=EVENT_STORE_DB)
    await event_store.initialize()
    logger.info("✓ Event Store initialized")

    snapshot_store = SnapshotStore(db_path=EVENT_STORE_DB)
    await snapshot_store.initialize()
    logger.info("✓ Snapshot Store initialized")

    projection = AccountProjection(db_path=READ_MODEL_DB)
    await projection.initialize()
    logger.info("✓ Account Projection initialized")

    # ─────────────────────────────────────────────────────────────
    # Step 2: Set up the Event Bus and subscribe projections
    # ─────────────────────────────────────────────────────────────
    # The event bus connects the write side (events) to the read side
    # (projections). When an event is stored and published, the projection
    # receives it and updates the read model.
    event_bus = EventBus()

    # Subscribe the projection to ALL event types
    # (it internally dispatches to the right handler)
    event_bus.subscribe_all(projection.handle_event)
    logger.info("✓ Event Bus configured with projection subscriptions")

    # ─────────────────────────────────────────────────────────────
    # Step 3: Create the Command Handler
    # ─────────────────────────────────────────────────────────────
    # The command handler needs all three: event store, event bus,
    # and snapshot store. It orchestrates the full write flow.
    command_handler = AccountCommandHandler(
        event_store=event_store,
        event_bus=event_bus,
        snapshot_store=snapshot_store,
    )
    logger.info("✓ Command Handler created")

    # ─────────────────────────────────────────────────────────────
    # Step 4: Inject dependencies into API routers
    # ─────────────────────────────────────────────────────────────
    command_api.set_command_handler(command_handler)
    query_api.set_dependencies(projection, event_store)
    logger.info("✓ API dependencies injected")

    logger.info("=" * 60)
    logger.info("  APPLICATION READY — Visit http://localhost:8000/docs")
    logger.info("=" * 60)

    yield  # App is running and serving requests

    # Cleanup on shutdown (nothing needed for SQLite)
    logger.info("Application shutting down")


# =============================================================================
# FastAPI Application
# =============================================================================

app = FastAPI(
    title="🏦 Event Sourcing Bank",
    description="""
## Learn Event Sourcing by Example

This application demonstrates all core event sourcing patterns using a
Bank Account domain:

### 🔵 Command API (Write Side)
- **Create Account** — Produces `AccountCreated` event
- **Deposit Money** — Produces `MoneyDeposited` event
- **Withdraw Money** — Produces `MoneyWithdrawn` event (with balance validation)
- **Transfer Money** — Produces `MoneyTransferredOut` + `MoneyTransferredIn` events
- **Close Account** — Produces `AccountClosed` event

### 🟢 Query API (Read Side — CQRS)
- **List Accounts** — Read from projection
- **Account Summary** — Denormalized account view
- **Transaction History** — Pre-computed transaction log
- **Account Statement** — Composite read model
- **Raw Event Stream** — See the actual events (educational!)
- **Rebuild Projections** — Replay all events to rebuild read models

### 📘 Key Concepts Demonstrated
- Event Store (append-only, optimistic concurrency)
- Aggregates (state from events, business rule enforcement)
- CQRS (separate read/write models)
- Projections (materialized views from events)
- Snapshots (performance optimization)
- Event Replay (rebuild from source of truth)
    """,
    version="1.0.0",
    lifespan=lifespan,
)

# CORS middleware — allow all origins for development
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

# Mount the CQRS routers
app.include_router(command_api.router)
app.include_router(query_api.router)


@app.get("/", tags=["Health"])
async def root():
    """Health check and welcome endpoint."""
    return {
        "application": "Event Sourcing Bank",
        "status": "running",
        "docs": "Visit /docs for interactive API documentation",
        "architecture": {
            "pattern": "Event Sourcing + CQRS",
            "event_store": "SQLite (append-only)",
            "read_models": "SQLite (projections)",
            "snapshot_store": "SQLite (optimization)",
            "event_bus": "In-process async",
        },
    }
