# 🏦 Event Sourcing Bank — Learn Event Sourcing by Example

A comprehensive **event sourcing** learning application built with Python and FastAPI. Uses a Bank Account domain to demonstrate every core event sourcing concept in depth.

## 🚀 Quick Start

```bash
# Install dependencies
pip install -e .

# Run the application
uvicorn app.main:app --reload --port 8000

# Open the interactive API docs
# → http://localhost:8000/docs
```

## 🏗️ Architecture Overview

```
┌─────────────────────────────────────────────────────────────────┐
│                        FastAPI Application                       │
│                                                                  │
│  ┌──────────────────────┐          ┌──────────────────────────┐ │
│  │   COMMAND API (POST)  │          │    QUERY API (GET)       │ │
│  │   /commands/*         │          │    /queries/*            │ │
│  └──────────┬───────────┘          └──────────┬───────────────┘ │
│             │                                  │                 │
│  ┌──────────▼───────────┐          ┌──────────▼───────────────┐ │
│  │   Command Handlers   │          │     Projections          │ │
│  │   (Orchestration)    │          │     (Read Models)        │ │
│  └──────────┬───────────┘          └──────────▲───────────────┘ │
│             │                                  │                 │
│  ┌──────────▼───────────┐          ┌──────────┴───────────────┐ │
│  │   Aggregates         │          │     Event Bus            │ │
│  │   (Business Rules)   │          │     (Pub/Sub)            │ │
│  └──────────┬───────────┘          └──────────▲───────────────┘ │
│             │                                  │                 │
│  ┌──────────▼──────────────────────────────────┴───────────────┐ │
│  │                  Event Store (SQLite)                        │ │
│  │                  Append-only • Immutable                     │ │
│  └─────────────────────────────────────────────────────────────┘ │
└─────────────────────────────────────────────────────────────────┘
```

## 📘 Event Sourcing Concepts Explained

### 1. Events as Source of Truth
Instead of storing current state (like "balance = $150"), we store **every change** that ever happened:
```
Event 1: AccountCreated(owner="Alice", balance=0)
Event 2: MoneyDeposited(amount=200)
Event 3: MoneyWithdrawn(amount=50)
→ Current State: balance = $150 (derived by replaying events)
```

### 2. Aggregates
Domain objects that enforce business rules and are **rebuilt from events**:
- BankAccount validates "no overdraft" before producing a withdrawal event
- State is never stored directly — it's computed from the event stream

### 3. Commands vs Events
| Commands | Events |
|---|---|
| "DepositMoney" (imperative) | "MoneyDeposited" (past tense) |
| Can be **rejected** | Already **happened** |
| Carry user intent | Carry what changed |

### 4. CQRS (Command Query Responsibility Segregation)
- **Write side**: Commands → Aggregates → Event Store
- **Read side**: Projections → Read Models → Query API
- Each side is independently optimized

### 5. Projections / Read Models
Denormalized views built from events, optimized for specific queries:
- Account Summary (balance, owner, status)
- Transaction History (with running balance)
- Can be **rebuilt from scratch** at any time!

### 6. Snapshots
Performance optimization to avoid replaying thousands of events:
- Periodically save a "snapshot" of aggregate state
- Load snapshot + replay only recent events

### 7. Event Replay
The superpower: rebuild projections by replaying all events through updated logic.

## 📁 Project Structure

```
app/
├── main.py                      # FastAPI entry point & wiring
├── core/                        # Framework (domain-agnostic)
│   ├── events.py                # Base DomainEvent + event factories
│   ├── event_store.py           # Append-only event persistence
│   ├── event_bus.py             # Async event publishing
│   ├── aggregate.py             # Abstract aggregate base class
│   ├── snapshot_store.py        # Snapshot persistence
│   └── commands.py              # Base command + domain commands
├── domain/                      # Business logic
│   ├── account.py               # BankAccount aggregate
│   └── command_handlers.py      # Command orchestration
├── projections/                 # Read side (CQRS)
│   ├── read_models.py           # Pydantic response schemas
│   └── projections.py           # Event → read model updaters
└── api/                         # HTTP interface
    ├── command_api.py           # POST endpoints (write side)
    └── query_api.py             # GET endpoints (read side)
```

## 🧪 Try It Out

### Step 1: Create accounts
```bash
curl -X POST http://localhost:8000/commands/create-account \
  -H "Content-Type: application/json" \
  -d '{"owner_name": "Alice", "initial_balance": 1000}'

curl -X POST http://localhost:8000/commands/create-account \
  -H "Content-Type: application/json" \
  -d '{"owner_name": "Bob", "initial_balance": 500}'
```

### Step 2: Make transactions
```bash
# Deposit
curl -X POST http://localhost:8000/commands/deposit \
  -H "Content-Type: application/json" \
  -d '{"account_id": "<ALICE_ID>", "amount": 200, "description": "Salary"}'

# Withdraw
curl -X POST http://localhost:8000/commands/withdraw \
  -H "Content-Type: application/json" \
  -d '{"account_id": "<ALICE_ID>", "amount": 50, "description": "Coffee"}'

# Transfer
curl -X POST http://localhost:8000/commands/transfer \
  -H "Content-Type: application/json" \
  -d '{"from_account_id": "<ALICE_ID>", "to_account_id": "<BOB_ID>", "amount": 100}'
```

### Step 3: Query the read side
```bash
# Account summary (from projection)
curl http://localhost:8000/queries/accounts/<ALICE_ID>

# Transaction history
curl http://localhost:8000/queries/accounts/<ALICE_ID>/transactions

# Raw event stream (educational!)
curl http://localhost:8000/queries/accounts/<ALICE_ID>/events
```

### Step 4: Rebuild projections
```bash
# Rebuild all read models from the event store
curl -X POST http://localhost:8000/queries/admin/rebuild-projections
```

## 🔑 Key Learning Points

1. **Read every `.py` file** — they're heavily commented with explanations
2. **Compare events vs projections** — use the `/events` endpoint to see raw events, then compare with `/accounts/{id}` to see the projected view
3. **Try the rebuild** — modify projection logic, rebuild, and see the changes
4. **Test business rules** — try withdrawing more than the balance
5. **Inspect optimistic concurrency** — the event store prevents conflicting writes
