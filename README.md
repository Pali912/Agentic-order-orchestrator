# Agentic Order Orchestrator

An event-driven order fulfillment platform. Orders flow through a multi-step saga over Kafka, every state change is searchable, and an LLM triage agent (via MCP tools) diagnoses failures and proposes fixes. Write actions need human approval. The whole stack runs locally with free tools.

![status](https://img.shields.io/badge/status-in%20progress-orange)

> **Status:** In progress. See the [Roadmap](#18-roadmap) for what is built so far. Anything not ticked there is planned, not implemented.

## Table of contents
1. [Goals and non-goals](#1-goals-and-non-goals)
2. [Architecture](#2-architecture)
3. [Tech stack](#3-tech-stack)
4. [Services](#4-services)
5. [Event model and Kafka topics](#5-event-model-and-kafka-topics)
6. [Data model](#6-data-model)
7. [Order lifecycle (saga)](#7-order-lifecycle-saga)
8. [Reliability mechanisms](#8-reliability-mechanisms)
9. [Search](#9-search)
10. [HTTP API](#10-http-api)
11. [MCP server](#11-mcp-server)
12. [Triage agent](#12-triage-agent)
13. [Evaluation harness](#13-evaluation-harness)
14. [Observability](#14-observability)
15. [Deployment and CI](#15-deployment-and-ci)
16. [Configuration](#16-configuration)
17. [Testing strategy](#17-testing-strategy)
18. [Roadmap](#18-roadmap)
19. [Repo layout](#19-repo-layout)
20. [Design decisions](#20-design-decisions)
21. [Limitations](#21-limitations)

---

## 1. Goals and non-goals

**Goals**
- Demonstrate reliable event-driven processing: outbox, idempotency, retries, dead-letter handling, compensation.
- Demonstrate a safe agentic workflow: tool access through MCP, human approval for writes, measured accuracy and cost.
- Run everything locally on a 16 GB laptop with free tools.

**Non-goals**
- Production-grade multi-broker Kafka or multi-node Elasticsearch.
- Real carrier or inventory integrations (they are simulated, with seeded failure injection).
- A customer-facing UI.

## 2. Architecture

```mermaid
flowchart LR
    C[Client] --> API[order-api]
    API -- "one transaction: order + outbox row" --> PG[(Postgres)]
    PG --> REL[outbox-relay]
    REL --> T1[[order.created]]
    T1 --> W[worker x N]
    W -- "status updates" --> PG
    W --> T2[[order.updated]]
    W -- "retryable failure" --> T3[[order.retry]]
    T3 --> W
    W -- "exhausted / poison" --> T4[[order.dlq]]
    T2 --> IDX[indexer]
    IDX --> ES[(Elasticsearch)]
    MCP[mcp-server] --> API
    MCP --> ES
    AG[triage-agent] --> MCP
    AG -- "approval requests" --> API
    H[Human] -- "approve / reject" --> API
```

## 3. Tech stack

| Concern | Choice |
|---|---|
| Language | Python 3.11+ |
| API | FastAPI, Uvicorn |
| Messaging | Apache Kafka (KRaft, single broker) via `aiokafka` |
| Database | PostgreSQL |
| Search | Elasticsearch (single node) |
| Agent tooling | MCP Python SDK |
| LLM | Groq free tier or local Ollama (tool-calling model, set with `LLM_MODEL`) |
| Containers | Docker, Docker Compose |
| Orchestration | Kubernetes via `kind` |
| CI | Jenkins (Jenkinsfile) |
| Metrics | Prometheus, Grafana |
| Quality | pytest, ruff |

## 4. Services

| Service | Responsibility |
|---|---|
| `order-api` | Accepts orders, serves status and search, manages approvals, writes order and outbox rows in one transaction |
| `outbox-relay` | Polls unpublished outbox rows, publishes them to Kafka, marks them published |
| `worker` (scalable) | Consumes `order.created`, runs the fulfillment saga, handles retries, DLQ and compensation |
| `indexer` | Consumes `order.updated` and indexes each event into Elasticsearch |
| `mcp-server` | Exposes order tools to any MCP client |
| `triage-agent` | LLM loop that investigates failures through MCP tools and proposes actions |

## 5. Event model and Kafka topics

All topics are keyed by `order_id`, so one order's events stay in order while workers scale across partitions.

| Topic | Partitions | Purpose |
|---|---|---|
| `order.created` | 3 | New orders |
| `order.updated` | 3 | Every status transition |
| `order.retry` | 3 | Failed steps waiting for their next attempt |
| `order.dlq` | 1 | Exhausted retries and poison messages |

Workers share the consumer group `fulfillment-workers`.

**Event envelope**
```json
{
  "event_id": "uuid",
  "order_id": "uuid",
  "type": "order.updated",
  "status": "carrier_allocated",
  "step": "allocate_carrier",
  "attempt": 1,
  "error": null,
  "not_before": null,
  "ts": "2026-12-10T10:00:00Z"
}
```

## 6. Data model

```sql
orders(id uuid pk, sku text, quantity int, status text,
       failed_step text, error text, attempts int,
       created_at timestamptz, updated_at timestamptz)

order_events(id uuid pk, order_id uuid, type text, payload jsonb, created_at timestamptz)

outbox(id bigserial pk, topic text, key text, payload jsonb,
       created_at timestamptz, published_at timestamptz null)

processed_events(consumer text, event_id uuid, processed_at timestamptz,
                 primary key (consumer, event_id))

inventory(sku text pk, available int, reserved int)

approvals(id uuid pk, order_id uuid, action text, reason text,
          status text,            -- pending | approved | rejected
          requested_at timestamptz, decided_at timestamptz null)

agent_runs(id uuid pk, started_at timestamptz, model text,
           prompt_tokens int, completion_tokens int, cost_usd numeric,
           steps int, outcome text)
```

## 7. Order lifecycle (saga)

```
created -> inventory_reserved -> carrier_allocated -> shipped -> fulfilled
                |                      |                 |
                +-------- failure -----+-----------------+
         retryable?  yes -> order.retry (backoff) -> back to the failed step
                     no  -> compensate -> cancelled / failed
         attempts > MAX_ATTEMPTS -> order.dlq
```

**Statuses:** `created`, `inventory_reserved`, `carrier_allocated`, `shipped`, `fulfilled`, `retrying`, `failed`, `cancelled`, `dlq`.

**Compensation:** if `ship` fails permanently, release the carrier allocation, then release the inventory reservation, then set the status to `failed`.

## 8. Reliability mechanisms

- **Transactional outbox.** `POST /orders` inserts the order row and an outbox row in one DB transaction, so an order can never exist without its event. The relay selects unpublished rows with `FOR UPDATE SKIP LOCKED`, publishes them, then sets `published_at`. Delivery is at-least-once.
- **Idempotent consumers.** Before handling an event, a consumer inserts `(consumer, event_id)` into `processed_events` in the same transaction as the state change. A duplicate insert means the event was already handled, so it is skipped.
- **Retry with backoff.** A retryable failure publishes to `order.retry` with `attempt + 1` and `not_before = now + BACKOFF_BASE_SECONDS * 2^attempt`. The retry consumer waits until `not_before`, then re-dispatches the failed step.
- **Dead-letter queue.** After `MAX_ATTEMPTS`, or for a message that cannot be parsed, the event goes to `order.dlq` with the payload, error and attempt count.
- **Partitioning.** Keying by `order_id` preserves per-order ordering.

**Failure taxonomy** (the agent reasons over this)

| Failure | Retryable | Handling |
|---|---|---|
| Inventory service timeout | Yes | Retry with backoff |
| Carrier API 5xx | Yes | Retry, then compensate |
| Out of stock | No | Cancel |
| Invalid SKU or payload | No | DLQ (poison message) |

**Failure injection.** Environment variables set per-step failure rates and types. A seeded random generator makes demos and evaluations reproducible.

## 9. Search

The `indexer` writes each event to an Elasticsearch `orders` index with `order_id`, `status`, `step`, `error`, `sku` and `ts`. The API exposes `GET /search`. Local settings: `ES_JAVA_OPTS=-Xms512m -Xmx512m`, `discovery.type=single-node`, security disabled (local use only).

## 10. HTTP API

| Method and path | Purpose |
|---|---|
| `POST /orders` | Create an order (returns 202) |
| `GET /orders/{id}` | Order with its event history |
| `GET /orders?status=` | List orders by status |
| `GET /search?q=&status=&sku=` | Full-text search over events |
| `GET /approvals?status=pending` | List approval requests |
| `POST /approvals/{id}/approve` | Approve and execute the action |
| `POST /approvals/{id}/reject` | Reject the action |
| `GET /healthz` | Liveness |
| `GET /metrics` | Prometheus metrics |

## 11. MCP server

| Tool | Type | Input | Returns |
|---|---|---|---|
| `get_order` | read | `order_id` | Order and event history |
| `search_orders` | read | `query`, `status?` | Matching orders |
| `list_failures` | read | `since?`, `limit?` | Failed and DLQ orders with errors |
| `retry_order` | write | `order_id`, `reason` | Creates a pending approval |
| `cancel_order` | write | `order_id`, `reason` | Creates a pending approval |

Write tools never act directly. They insert an `approvals` row. The action runs only after a human calls `POST /approvals/{id}/approve`.

## 12. Triage agent

- **Loop:** system prompt, LLM call, tool calls, results returned, repeated up to `AGENT_MAX_STEPS`.
- **Prompt rules:** investigate with read tools first, propose a retry only for retryable failures, propose a cancel for non-retryable ones, always give a reason, never claim an action ran before approval.
- **Output:** structured diagnosis with `root_cause`, `retryable`, `proposed_action` and `confidence`.
- **Cost tracking:** each run records prompt tokens, completion tokens, latency and cost (tokens times the model's published price) in `agent_runs`.
- **Safeguards:** step cap, per-run token budget, tool-argument validation, and treating order fields as untrusted text so an injected instruction in an error message cannot change behaviour.

## 13. Evaluation harness

- `eval/scenarios.json` holds 15 to 20 cases. Each has a seeded failure, the expected diagnosis and the expected action.
- `eval/run_eval.py` resets state, injects the failure, runs the agent and scores:
  - Diagnosis accuracy
  - Action correctness
  - Approval-gate compliance (target: zero violations)
  - Average steps, tokens and cost per case
- Results are written to `eval/results.md` and copied into this README once available.
- Add a short delay between cases to respect free-tier rate limits.

**Results:** _not yet measured_

## 14. Observability

- **Metrics:** `orders_created_total`, `orders_failed_total`, `step_duration_seconds`, `retries_total`, `dlq_total`, consumer lag, `agent_run_cost_usd`.
- **Dashboards:** throughput, failure rate by step, retries versus DLQ, consumer lag, agent cost over time.
- **Logs:** structured JSON with `order_id` and `event_id` on every line.

## 15. Deployment and CI

- **Docker Compose** is the development environment: Kafka, Postgres, Elasticsearch and the services.
- **Kubernetes (`kind`):** Deployments for api, relay, worker, indexer and mcp-server; Services; a ConfigMap for settings; a Secret for the LLM key; an HPA on the worker (needs metrics-server). Kafka and Postgres stay in Compose or run as single-replica pods.
- **Jenkins:** Jenkinsfile stages are checkout, lint (ruff), unit tests (pytest), build images, Compose integration test, tag.
- **RAM budget (16 GB laptop):** do not run Compose, `kind`, Jenkins and monitoring at once. Run them phase by phase and set Docker Desktop's memory limit to about 8 GB.

## 16. Configuration

| Variable | Purpose |
|---|---|
| `KAFKA_BOOTSTRAP` | Kafka bootstrap servers |
| `DATABASE_URL` | Postgres connection string |
| `ES_URL` | Elasticsearch URL |
| `LLM_API_KEY`, `LLM_MODEL` | LLM provider key and model name |
| `MAX_ATTEMPTS` | Retry limit before DLQ |
| `BACKOFF_BASE_SECONDS` | Base delay for exponential backoff |
| `FAILURE_SEED` | Seed for reproducible failure injection |
| `FAIL_RATE_INVENTORY`, `FAIL_RATE_CARRIER` | Per-step failure rates |
| `AGENT_MAX_STEPS`, `AGENT_TOKEN_BUDGET` | Agent loop limits |

## 17. Testing strategy

- **Unit:** saga step logic, backoff calculation, failure classification.
- **Integration (Compose):**
  - A duplicate delivery produces one effect.
  - Killing a worker mid-order loses nothing.
  - Retry exhaustion lands in the DLQ.
  - Compensation releases inventory.
  - An unapproved write action never executes.
- **Agent:** the evaluation harness in section 13.

## 18. Roadmap

**Phase 0: Setup (about 1 hr)**
- [ ] Repo, folder structure, README
- [ ] Docker Desktop, `kind`, `kubectl`, Python 3.11, LLM API key

**Phase 1: Core event flow (about 5 hrs)**
- [ ] Compose with Kafka and Postgres
- [ ] Order API with create, get and list
- [ ] Worker running the three-step saga and publishing `order.updated`
- [ ] API tests

**Phase 2: Reliability (about 6 hrs)**
- [ ] Transactional outbox and relay
- [ ] Idempotent consumers
- [ ] Retry topic with backoff
- [ ] Dead-letter topic
- [ ] Saga compensation
- [ ] Failure injection and reliability tests

**Phase 3: Search and agent (about 8 hrs)**
- [ ] Elasticsearch and indexer
- [ ] Search endpoint
- [ ] MCP server (3 read tools, 2 write tools)
- [ ] Approvals flow
- [ ] Triage agent with token and cost logging

**Phase 4: Evaluation (about 2 hrs)**
- [ ] Scenario set
- [ ] Eval script and results table

**Phase 5: Operations (about 7 hrs)**
- [ ] Kubernetes manifests on `kind`
- [ ] Jenkinsfile
- [ ] Prometheus and Grafana (stretch)
- [ ] HPA (stretch)

**Phase 6: Polish (about 3 hrs)**
- [ ] Architecture diagram check, demo GIF, results in README
- [ ] Limitations and next steps reviewed

## 19. Repo layout

```
agentic-order-orchestrator/
├── services/
│   ├── order-api/
│   ├── outbox-relay/
│   ├── worker/
│   ├── indexer/
│   ├── mcp-server/
│   └── triage-agent/
├── eval/
├── k8s/
├── monitoring/
├── tests/
├── docs/
├── docker-compose.yml
├── Jenkinsfile
└── README.md
```

## 20. Design decisions

| Decision | Why |
|---|---|
| Transactional outbox | Writing to the DB then publishing to Kafka can lose events if the process dies in between. One transaction removes that gap. |
| Idempotent consumers, not "exactly once" | Kafka delivery with this setup is at-least-once, so handlers must tolerate duplicates. |
| Key by `order_id` | Keeps per-order ordering while allowing parallel workers. |
| Human approval for write tools | An agent acting on its own diagnosis can make bad changes, so writes are proposals until a person approves. |
| Seeded failure injection | Makes demos and agent evaluation reproducible. |
| MCP for tools | Any MCP-compatible client can use the same tools without custom glue. |

## 21. Limitations

- Single Kafka broker and single-node Elasticsearch, so there is no replication.
- Inventory and carriers are simulated.
- Security is disabled on local Elasticsearch, and the approval endpoints have no real authentication yet.
- Agent accuracy is measured on synthetic failures only.
