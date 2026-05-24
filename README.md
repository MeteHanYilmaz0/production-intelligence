# Production Intelligence Platform

An AI-assisted production intelligence platform for observing a distributed transaction system, detecting anomalies, inferring likely root causes, and generating operator-friendly incident explanations.

This repository is built as a portfolio-scale, production-inspired system. It is intentionally more than a CRUD demo: it includes a real message queue, durable transaction state, OpenTelemetry ingestion, anomaly detection, incident grouping, an LLM explanation layer with deterministic fallback, a React operations console, Prometheus metrics, Grafana dashboards, and integration tests that exercise failure scenarios end to end.

## What Makes This Project Different

Most sample microservice projects stop at service-to-service calls. This project focuses on what happens after the system starts failing.

- It models a full distributed transaction flow instead of isolated endpoints.
- It uses RabbitMQ for asynchronous transaction processing and dead-letter handling.
- It persists transaction events so flows can be reconstructed later.
- It ingests telemetry through OpenTelemetry and normalizes trace/log data into PostgreSQL.
- It detects multiple anomaly categories: latency, dependency flow, queue backlog, deployment regression, and infrastructure failure.
- It combines rule-based detection, statistical baseline checks, and flow validation.
- It groups anomaly findings into incidents and supports incident lifecycle actions.
- It provides deterministic fallback explanations when no LLM API key is configured, so the stack works locally without paid services.
- It includes failure injection endpoints and integration tests that verify real degraded behavior.

## Architecture

```text
Client / Dashboard
  -> Dashboard Frontend
  -> Dashboard Backend
  -> API Gateway
  -> User Service
  -> Transaction Service
  -> RabbitMQ
  -> Integration Worker
  -> External Provider Mock
  -> Transaction Service status update
  -> PostgreSQL
```

Telemetry and intelligence pipeline:

```text
FastAPI services
  -> OpenTelemetry Collector
  -> Telemetry Normalizer
  -> PostgreSQL
  -> Telemetry Correlator
  -> Anomaly Engine
  -> LLM Layer
  -> Dashboard
```

Supporting observability stack:

```text
OpenTelemetry Collector -> Prometheus -> Grafana
RabbitMQ Management API -> Dashboard Backend -> Dashboard Frontend
```

## Core Services

| Component | Responsibility |
| --- | --- |
| API Gateway | Public transaction entrypoint. Validates users and forwards transaction creation requests. |
| User Service | Demo user validation boundary. Emits logs, metrics, and traces. |
| Transaction Service | Persists transactions, stores event history, implements an outbox publisher, and updates final status. |
| RabbitMQ | Durable async transport for `transaction.created` events and dead-letter queue behavior. |
| Integration Worker | Consumes transaction events, calls the external provider, handles retries, and updates status. |
| External Provider Mock | Simulates an external dependency with slowdown, outage, and error-rate modes. |
| Telemetry Normalizer | Receives telemetry and OTLP trace/log payloads, normalizes them, and stores them in PostgreSQL. |
| Telemetry Correlator | Reconstructs transaction flow timelines from persisted events. |
| Anomaly Engine | Extracts features, runs detectors, scores anomalies, infers root cause, and groups incidents. |
| LLM Layer | Produces explanations and summaries using an OpenAI-compatible API or deterministic fallback. |
| Dashboard Backend | Facade for dashboard workflows, anomaly evaluation, incident actions, and failure injection. |
| Dashboard Frontend | React operator console for running flows, injecting failures, and reviewing incidents. |

## Tech Stack

- Python / FastAPI
- React / Vite
- PostgreSQL
- RabbitMQ
- OpenTelemetry Collector
- Prometheus
- Grafana
- scikit-learn
- Docker Compose
- Pytest integration tests

## Repository Layout

```text
production-intelligence/
|-- anomaly-engine/          # Detection, scoring, root cause inference, incident grouping
|-- dashboard/
|   |-- backend/             # FastAPI dashboard facade
|   `-- frontend/            # React operator console
|-- database/                # PostgreSQL initialization schema
|-- infra/
|   |-- docker-compose/      # Main local stack
|   |-- grafana/             # Provisioned dashboards and datasources
|   `-- prometheus/          # Prometheus scrape configuration
|-- llm-layer/               # Explanation and summarization layer
|-- schemas/                 # JSON schemas for domain events
|-- scripts/                 # Local smoke and integration test helpers
|-- services/                # Demo distributed transaction services
|-- telemetry/               # OpenTelemetry collector, normalizer, correlator
|-- tests/                   # End-to-end integration tests
|-- PROJECT_BRAIN.md         # Project decisions and constraints
`-- README.md
```

## Prerequisites

Install these before running the project:

- Docker Desktop with Docker Compose v2
- Git
- Python 3.12+ if you want to run tests from the host
- Node.js 20+ only if you want to work on the frontend outside Docker

Docker Desktop must be running before starting the stack.

On Windows, run the commands in PowerShell.

## Quick Start

Clone the repository:

```powershell
git clone https://github.com/MeteHanYilmaz0/production-intelligence.git
cd production-intelligence
```

Start the full stack:

```powershell
cd infra/docker-compose
docker compose up --build
```

Wait until the services finish building and health checks stabilize. The first build can take several minutes because each FastAPI service and the React frontend are built as separate containers.

Open the main UIs:

| UI | URL |
| --- | --- |
| Dashboard | http://localhost:3000 |
| Grafana | http://localhost:3001 |
| Prometheus | http://localhost:9090 |
| RabbitMQ Management | http://localhost:15672 |

Default local credentials:

| Service | Username | Password |
| --- | --- | --- |
| Grafana | `admin` | `admin` |
| RabbitMQ Management | `guest` | `guest` |

These credentials are for local development only.

## Local Ports

| Component | URL |
| --- | --- |
| Dashboard Frontend | http://localhost:3000 |
| Grafana | http://localhost:3001 |
| Prometheus | http://localhost:9090 |
| RabbitMQ Management | http://localhost:15672 |
| API Gateway | http://localhost:8080 |
| User Service | http://localhost:8081 |
| Transaction Service | http://localhost:8082 |
| Integration Worker | http://localhost:8083 |
| External Provider Mock | http://localhost:8084 |
| Telemetry Normalizer | http://localhost:8090 |
| Telemetry Correlator | http://localhost:8091 |
| Anomaly Engine | http://localhost:8092 |
| LLM Layer | http://localhost:8093 |
| Dashboard Backend | http://localhost:8094 |

## Running a Transaction Manually

After the stack is running, create a transaction through the API gateway:

```powershell
Invoke-RestMethod `
  -Method Post `
  -Uri http://localhost:8080/transactions `
  -ContentType "application/json" `
  -Body '{"user_id":"demo-user","amount":42.5,"currency":"USD"}'
```

The response includes a `transaction_id`. Use it to inspect the final status:

```powershell
Invoke-RestMethod http://localhost:8082/transactions/<transaction_id>
```

Reconstruct the flow:

```powershell
Invoke-RestMethod http://localhost:8091/transactions/<transaction_id>/flow
```

Evaluate the transaction for anomalies:

```powershell
Invoke-RestMethod `
  -Method Post `
  -Uri http://localhost:8092/anomalies/evaluate `
  -ContentType "application/json" `
  -Body '{"transaction_id":"<transaction_id>","window_minutes":30}'
```

## Failure Scenarios

The dashboard backend exposes failure injection endpoints. They are useful for demos and for verifying the anomaly pipeline.

| Scenario | Endpoint |
| --- | --- |
| External provider slowdown | `POST /failure-scenarios/external-provider-slowdown` |
| External provider outage | `POST /failure-scenarios/external-provider-outage` |
| Queue consumer crash | `POST /failure-scenarios/queue-consumer-crash` |
| Deployment regression | `POST /failure-scenarios/deployment-regression` |
| Infrastructure failure | `POST /failure-scenarios/infrastructure-failure` |
| Reset all mutable failure modes | `POST /failure-scenarios/reset` |

Example:

```powershell
Invoke-RestMethod `
  -Method Post `
  -Uri http://localhost:8094/failure-scenarios/external-provider-slowdown `
  -ContentType "application/json" `
  -Body '{}'
```

Then create a transaction and evaluate it. The anomaly engine should report a latency-related finding once enough baseline history exists.

Always reset failure modes after a demo:

```powershell
Invoke-RestMethod `
  -Method Post `
  -Uri http://localhost:8094/failure-scenarios/reset `
  -ContentType "application/json" `
  -Body '{}'
```

## Tests

The integration tests expect the Docker Compose stack to be running.

From the repository root:

```powershell
.\scripts\run-integration-tests.ps1
```

The suite covers:

- service health checks
- durable OTLP trace/log ingest
- normal transaction completion
- transaction flow reconstruction
- normal-flow false-positive protection
- provider slowdown anomaly detection
- provider outage retry and DLQ behavior
- queue consumer crash and recovery behavior
- deployment regression detection
- infrastructure anomaly detection
- outbox, queue status, and incident lifecycle checks
- reset behavior after failure injection

You can also run the smoke test:

```powershell
.\scripts\smoke-test.ps1
```

## Optional LLM Configuration

The project works without an LLM key. If no API key is provided, the LLM layer returns deterministic fallback explanations while preserving the same endpoint contract.

To enable a real OpenAI-compatible LLM call, create a local `.env` file in the repository root:

```env
LLM_API_KEY=your_api_key_here
LLM_BASE_URL=
LLM_MODEL=gpt-4o-mini
LLM_TIMEOUT_SECONDS=8
```

Then start the stack from `infra/docker-compose`:

```powershell
docker compose up --build
```

Do not commit `.env`. It is intentionally ignored by Git.

## Important Implementation Notes

- The transaction service uses an outbox-style publisher so events are first stored in PostgreSQL before being published to RabbitMQ.
- The worker includes retry metadata, duplicate protection, and dead-letter queue support.
- The normalizer ingests real OTLP protobuf trace/log payloads from the collector.
- The anomaly engine uses persisted transaction and telemetry data instead of only in-memory request state.
- Latency detection uses rolling baseline behavior and avoids false positives when history is insufficient.
- Anomaly scoring returns a stable `0-1` score with severity mapping.
- Incident grouping uses root cause, anomaly type, confidence bucket, evidence fingerprint, and time window.

## Useful Docker Commands

Start or rebuild:

```powershell
cd infra/docker-compose
docker compose up --build
```

Run in the background:

```powershell
docker compose up --build -d
```

View logs:

```powershell
docker compose logs -f
```

View one service:

```powershell
docker compose logs -f anomaly-engine
```

Stop the stack:

```powershell
docker compose down
```

Stop and remove database volume:

```powershell
docker compose down -v
```

Use `docker compose down -v` only when you want to reset all persisted local data.

## Current Scope

This is a local, Docker Compose based production-intelligence prototype. It intentionally focuses on distributed transaction observability, anomaly detection, root-cause reasoning, and incident explanation.

Authentication, RBAC, Kubernetes manifests, multi-environment deployment, and hardened production secret management are outside the current MVP scope.

## Project Constraint

`PROJECT_BRAIN.md` is the source of truth for architectural decisions. The architecture should not be changed without an explicit decision.
