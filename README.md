# Agentic Supply Chain Order Orchestrator

An event-driven order fulfillment system built with **FastAPI, PostgreSQL, Apache Kafka, Elasticsearch, MCP, and a local LLM agent**.

The project demonstrates reliable order processing through an asynchronous event-driven architecture, saga-based fulfillment, retry and dead-letter handling, human-approved write operations, and AI-assisted incident triage.

> **Project type:** Local development and portfolio prototype
> **Test status:** 14 automated tests passing
> **LLM runtime:** Ollama with `qwen3.5:2b`

## Architecture

```mermaid
flowchart TD
    A[Client] --> B[FastAPI Order API]
    B --> C[(PostgreSQL)]
    C --> D[Transactional Outbox]
    D --> E[Outbox Relay]
    E --> F[Apache Kafka]

    F --> G[Fulfillment Worker]
    G --> C
    G --> H[Retry Scheduler]
    H --> F
    G --> I[Dead Letter Queue]

    G --> J[Order Updated Events]
    J --> K[Elasticsearch Indexer]
    K --> L[(Elasticsearch)]

    M[Approval API] --> C
    M --> N[Approval Executor]
    N --> F

    O[MCP Server] --> B
    P[AI Triage Agent] --> O
    P --> Q[Ollama LLM]

    B --> R[Prometheus]
    G --> R
    R --> S[Grafana]
```

## Key Features

- **Event-driven order processing:** Kafka-based asynchronous communication between system components.
- **Transactional outbox pattern:** Stores order events in PostgreSQL before reliably publishing them to Kafka.
- **Saga-based fulfillment:** Coordinates inventory reservation, carrier allocation, shipping, and order completion.
- **Retry and failure handling:** Supports retry scheduling, exponential backoff, event deduplication, and dead-letter handling.
- **Compensation logic:** Handles failures during multi-step fulfillment workflows.
- **Order search:** Indexes order information in Elasticsearch.
- **Human-in-the-loop approval:** Retry and cancellation write operations require approval before execution.
- **MCP integration:** Exposes order-management and operational tools to an AI agent.
- **AI incident triage:** Uses Ollama to investigate order failures, collect evidence, and generate incident reports.
- **Monitoring:** Exposes application and worker metrics to Prometheus and visualizes them in Grafana.

## Technology Stack

| Area | Technologies |
|---|---|
| Backend API | Python, FastAPI |
| Database | PostgreSQL, SQLAlchemy, Alembic |
| Messaging | Apache Kafka |
| Search | Elasticsearch |
| Agent integration | Model Context Protocol (MCP) |
| Local LLM | Ollama, Qwen 3.5 2B |
| Monitoring | Prometheus, Grafana |
| Testing | Pytest |
| Infrastructure | Docker, Docker Compose |

## Project Structure

```text
agentic-order-orchestrator/
├── services/
│   ├── order-api/           # FastAPI application and database migrations
│   ├── worker/              # Fulfillment worker and failure policies
│   ├── outbox-relay/        # Reliable outbox event publisher
│   ├── retry-scheduler/     # Retry job scheduler
│   ├── indexer/             # Elasticsearch indexing
│   ├── approval-executor/   # Executes approved actions
│   ├── mcp-server/          # MCP tools and server
│   └── triage-agent/        # LLM-powered incident triage
├── monitoring/
│   └── prometheus.yml
├── tests/
├── artifacts/               # Generated locally; excluded from Git
├── docker-compose.yml
├── docker-compose.monitoring.yml
├── .env.example
├── .gitignore
├── pytest.ini
└── README.md
```

## Prerequisites

Install the following before running the project:

- Python 3.11
- Docker Desktop with Docker Compose
- Git
- Ollama (for AI incident triage)

The local LLM component requires the Ollama model used in the project:

```powershell
ollama pull qwen3.5:2b
```

## Setup

### 1. Clone the repository

```powershell
git clone <YOUR_GITHUB_REPOSITORY_URL>
cd agentic-order-orchestrator
```

### 2. Create a virtual environment

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
```

### 3. Install dependencies

```powershell
Get-ChildItem services -Recurse -Filter requirements.txt |
    ForEach-Object {
        python -m pip install -r $_.FullName
    }
```

### 4. Configure environment variables

```powershell
Copy-Item .env.example .env
```

Update `.env` with your local database password. The `POSTGRES_PASSWORD` value must match the password in `DATABASE_URL`.

Example database connection:

```text
POSTGRES_DB=orders_db
POSTGRES_USER=orchestrator
POSTGRES_PASSWORD=your_local_password
DATABASE_URL=postgresql+asyncpg://orchestrator:your_local_password@localhost:5432/orders_db
```

Keep `.env` private. Never commit real credentials.

### 5. Start infrastructure

```powershell
docker compose up -d
```

This starts PostgreSQL, Kafka, Elasticsearch, and Kafka UI.

### 6. Apply database migrations

```powershell
Push-Location services/order-api
alembic upgrade head
Pop-Location
```

## Running the Services

Run each long-running service in a separate PowerShell terminal from the project root, with the virtual environment activated.

| Service | Command |
|---|---|
| Order API | Run Uvicorn from `services/order-api` |
| Fulfillment worker | `python services/worker/main.py` |
| Outbox relay | `python services/outbox-relay/main.py` |
| Retry scheduler | `python services/retry-scheduler/main.py` |
| Elasticsearch indexer | `python services/indexer/main.py` |
| Approval executor | `python services/approval-executor/main.py` |
| MCP server | `python services/mcp-server/main.py` |

Start the API from its service directory:

```powershell
Push-Location services/order-api
python -m uvicorn app.main:app --host 0.0.0.0 --port 8000
```

The triage agent is invoked on demand after the MCP server and Ollama are available:

```powershell
$env:OLLAMA_NUM_CTX="8192"

python services/triage-agent/main.py `
    --order-id "<ORDER_ID>" `
    --max-tool-rounds 3
```

Replace `<ORDER_ID>` with an existing order ID.

## API and Operational Interfaces

| Component | Address |
|---|---|
| Order API | `http://localhost:8000` |
| FastAPI Swagger UI | `http://localhost:8000/docs` |
| API health | `http://localhost:8000/healthz` |
| API readiness | `http://localhost:8000/readyz` |
| Kafka UI | `http://localhost:8080` |
| Elasticsearch | `http://localhost:9200` |
| MCP server | `http://localhost:8010/mcp` |
| Prometheus | `http://localhost:9090` |
| Grafana | `http://localhost:3000` |

The API provides order creation, order retrieval, order listing, order search, health checks, and approval workflow endpoints.

## MCP Tools

The MCP server exposes six operational tools:

| Tool | Purpose |
|---|---|
| `get_order` | Retrieve order details |
| `search_orders` | Search orders |
| `list_failures` | Inspect fulfillment failures |
| `list_approvals` | Retrieve pending and historical approvals |
| `retry_order` | Request an order retry |
| `cancel_order` | Request order cancellation |

Write operations create approval requests. The approval executor performs the action only after an authorized human decision.

## Monitoring

The monitoring stack is defined in `docker-compose.monitoring.yml`.

Start it using:

```powershell
docker compose -f docker-compose.yml -f docker-compose.monitoring.yml up -d prometheus grafana
```

Prometheus collects API and fulfillment worker metrics, including:

- HTTP request counts and latency
- Processed worker events
- Scheduled retries
- Processing errors
- Dead-letter messages
- Worker health

Grafana provides dashboards for observing API activity and fulfillment worker behavior.

The supplied local Grafana configuration uses a demo administrator password. Change it before exposing Grafana outside a trusted local environment.

## Testing

Run the automated test suite:

```powershell
python -m pytest -v
```

**Latest verified result: 14 tests passed.**

The automated tests cover worker failure policies, retry behavior, and API order search. Approval, MCP write safeguards, and order fulfillment were also exercised through manual end-to-end checks.

## Reliability and Safety Design

- PostgreSQL-backed transactional outbox for reliable event publication.
- Consumer-side event deduplication.
- Retry scheduling with backoff.
- Dead-letter handling for failed events.
- Saga compensation for multi-step fulfillment failures.
- Human approval before executing MCP-requested write operations.
- Separate approval and execution responsibilities.

## Current Scope and Limitations

This is a local prototype designed to demonstrate distributed-system and agentic workflow concepts. It is not a production-hardened deployment.

The automated test suite is focused on selected worker and API behavior; not every distributed workflow has automated integration coverage. The local Docker configuration also uses development-oriented settings, including disabled Elasticsearch security and plaintext Kafka communication. Production deployment would require authentication, secrets management, secured communication, broader integration testing, and deployment-specific operational controls.

## Author

Developed as a portfolio project demonstrating backend engineering, event-driven architecture, distributed workflows, human-in-the-loop AI

<!-- FINAL_BENCHMARK_RESULTS_START -->

# Local Order Orchestrator Benchmark Report

**Run date (UTC):** 2026-12-12T04:04:08.402516+00:00

## Test environment
- OS: Windows-10-10.0.26300-SP0
- CPU: AMD Ryzen 7 7435HS
- Cores / logical processors: 8 / 16
- RAM: 15.82 GB
- GPU: NVIDIA GeForce RTX 4050 Laptop GPU
- Python: 3.11.9
- Database: 13 MB

## Automated tests
- Pytest exit code: 0
- Result: `..............                                                           [100%]
14 passed in 0.61s`

## Baseline sustained-arrival tests

The load generator schedules order-creation requests at a fixed target arrival rate. It does not wait for one order to finish before submitting the next. Completion is checked directly in PostgreSQL; latency is calculated from the database `created_at` and terminal `updated_at` timestamps.

| Run | Target arrival | Submitted | Fulfilled | Success | Full batch duration | Fulfilled/min incl. drain | Mean DB latency | P95 DB latency | P99 DB latency |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| sustained_5_rps | 5.0/s | 300 | 300 | 100.0% | 61.9s | 290.9 | 2.055s | 2.553s | 2.74s |
| sustained_8_rps_trial_1 | 8.0/s | 480 | 480 | 100.0% | 62.0s | 464.7 | 2.354s | 2.888s | 3.048s |
| sustained_8_rps_trial_2 | 8.0/s | 480 | 480 | 100.0% | 62.5s | 460.9 | 2.408s | 2.918s | 3.224s |

## Controlled failure-injection test

- Orders submitted: 100
- Terminal status counts: `{"fulfilled": 100}`
- Orders with at least one retry scheduled: 44
- Fulfilled after retry was scheduled: 44
- Retry recovery rate among retry-affected orders: 100.0%
- DLQ orders: 0
- Carrier allocation states: `[{"count": 100, "status": "fulfilled"}]`
- Shipment states: `[{"count": 100, "status": "fulfilled"}]`
- Reserved inventory after drain: 0
- Injected failure rates: 20% independently configured for inventory reservation, carrier allocation and shipping, with the configured retry limit and backoff from `.env`.

## Measurement notes and limitations

- These are local prototype measurements on the machine described above, not production capacity claims.
- Baseline runs use zero configured failure-injection rates. The failure campaign is reported separately and must not be mixed with baseline throughput.
- Throughput is calculated as fulfilled orders divided by full elapsed time from the first scheduled request until the batch drains, including the drain period.
- Latency uses PostgreSQL order creation and final state-transition timestamps, not client polling detection time.
- A short local benchmark is not a substitute for multi-hour soak tests, multi-node deployment tests, or independently repeated runs on production-like infrastructure.
- Docker resource snapshots are included in the JSON artifact.

**Artifacts:** `benchmark-results/final_benchmark_20261212T040408Z.json` and `benchmark-results/final_benchmark_20261212T040408Z.md`

<!-- FINAL_BENCHMARK_RESULTS_END -->
