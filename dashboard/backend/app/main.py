import os
from typing import Any

import requests
from fastapi import FastAPI, HTTPException
from fastapi.responses import Response
from prometheus_client import CONTENT_TYPE_LATEST, Counter, generate_latest
from pydantic import BaseModel, Field

try:
    from opentelemetry import trace
    from opentelemetry.exporter.otlp.proto.grpc.trace_exporter import OTLPSpanExporter
    from opentelemetry.instrumentation.fastapi import FastAPIInstrumentor
    from opentelemetry.instrumentation.requests import RequestsInstrumentor
    from opentelemetry.sdk.resources import Resource
    from opentelemetry.sdk.trace import TracerProvider
    from opentelemetry.sdk.trace.export import BatchSpanProcessor
except Exception:  # pragma: no cover
    trace = None


SERVICE_NAME = os.getenv("SERVICE_NAME", "dashboard-backend")
OTLP_ENDPOINT = os.getenv("OTEL_EXPORTER_OTLP_ENDPOINT", "http://otel-collector:4317")
API_GATEWAY_URL = os.getenv("API_GATEWAY_URL", "http://api-gateway:8080")
TRANSACTION_SERVICE_URL = os.getenv("TRANSACTION_SERVICE_URL", "http://transaction-service:8080")
PROVIDER_URL = os.getenv("EXTERNAL_PROVIDER_URL", "http://external-provider-mock:8080")
WORKER_URL = os.getenv("INTEGRATION_WORKER_URL", "http://integration-worker:8080")
NORMALIZER_URL = os.getenv("TELEMETRY_NORMALIZER_URL", "http://telemetry-normalizer:8080")
CORRELATOR_URL = os.getenv("TELEMETRY_CORRELATOR_URL", "http://telemetry-correlator:8080")
ANOMALY_ENGINE_URL = os.getenv("ANOMALY_ENGINE_URL", "http://anomaly-engine:8080")
LLM_LAYER_URL = os.getenv("LLM_LAYER_URL", "http://llm-layer:8080")
RABBITMQ_MANAGEMENT_URL = os.getenv("RABBITMQ_MANAGEMENT_URL", "http://rabbitmq:15672")
RABBITMQ_MANAGEMENT_USER = os.getenv("RABBITMQ_MANAGEMENT_USER", "guest")
RABBITMQ_MANAGEMENT_PASSWORD = os.getenv("RABBITMQ_MANAGEMENT_PASSWORD", "guest")
TRANSACTION_QUEUE = os.getenv("TRANSACTION_QUEUE", "integration.transaction.created")
TRANSACTION_DLQ = os.getenv("TRANSACTION_DLQ", "integration.transaction.created.dlq")

REQUESTS = Counter("dashboard_backend_requests_total", "Dashboard backend requests", ["endpoint"])


class CreateTransactionRequest(BaseModel):
    user_id: str = "demo-user"
    amount: float = Field(default=42.5, gt=0)
    currency: str = Field(default="USD", min_length=3, max_length=3)


class EvaluationRequest(BaseModel):
    transaction_id: str | None = None
    window_minutes: int = 15


def setup_observability(app: FastAPI) -> None:
    if trace is None:
        return
    resource = Resource.create({"service.name": SERVICE_NAME})
    provider = TracerProvider(resource=resource)
    provider.add_span_processor(BatchSpanProcessor(OTLPSpanExporter(endpoint=OTLP_ENDPOINT, insecure=True)))
    trace.set_tracer_provider(provider)
    RequestsInstrumentor().instrument()
    FastAPIInstrumentor.instrument_app(app)


def post_json(url: str, payload: dict[str, Any]) -> dict[str, Any]:
    response = requests.post(url, json=payload, timeout=10)
    if response.status_code >= 400:
        raise HTTPException(status_code=response.status_code, detail=response.text)
    return response.json()


def get_json(url: str) -> dict[str, Any]:
    response = requests.get(url, timeout=10)
    if response.status_code >= 400:
        raise HTTPException(status_code=response.status_code, detail=response.text)
    return response.json()


def patch_json(url: str, payload: dict[str, Any]) -> dict[str, Any]:
    response = requests.patch(url, json=payload, timeout=10)
    if response.status_code >= 400:
        raise HTTPException(status_code=response.status_code, detail=response.text)
    return response.json()


def rabbitmq_get(path: str) -> dict[str, Any]:
    response = requests.get(
        f"{RABBITMQ_MANAGEMENT_URL}{path}",
        auth=(RABBITMQ_MANAGEMENT_USER, RABBITMQ_MANAGEMENT_PASSWORD),
        timeout=5,
    )
    if response.status_code == 404:
        return {}
    if response.status_code >= 400:
        raise HTTPException(status_code=response.status_code, detail=response.text)
    return response.json()


def rabbitmq_post(path: str, payload: dict[str, Any]) -> dict[str, Any] | list[dict[str, Any]]:
    response = requests.post(
        f"{RABBITMQ_MANAGEMENT_URL}{path}",
        json=payload,
        auth=(RABBITMQ_MANAGEMENT_USER, RABBITMQ_MANAGEMENT_PASSWORD),
        timeout=5,
    )
    if response.status_code == 404:
        return {}
    if response.status_code >= 400:
        raise HTTPException(status_code=response.status_code, detail=response.text)
    return response.json()


app = FastAPI(title="Dashboard Backend", version="0.1.0")
setup_observability(app)


@app.get("/health")
def health() -> dict:
    return {"status": "ok", "service": SERVICE_NAME}


@app.get("/metrics")
def metrics_endpoint() -> Response:
    return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)


@app.get("/overview")
def overview() -> dict:
    REQUESTS.labels(endpoint="overview").inc()
    anomalies = get_json(f"{ANOMALY_ENGINE_URL}/anomalies/recent?limit=10")
    incidents = get_json(f"{ANOMALY_ENGINE_URL}/incidents/recent?limit=10")
    outbox = get_json(f"{TRANSACTION_SERVICE_URL}/outbox/status?limit=5")
    queues = queue_status()
    return {
        "anomalies": anomalies.get("anomalies", []),
        "incidents": incidents.get("incidents", []),
        "outbox": outbox,
        "queues": queues,
    }


@app.post("/transactions")
def create_transaction(payload: CreateTransactionRequest) -> dict:
    REQUESTS.labels(endpoint="transactions").inc()
    return post_json(f"{API_GATEWAY_URL}/transactions", payload.model_dump())


@app.get("/transactions/{transaction_id}/flow")
def transaction_flow(transaction_id: str) -> dict:
    REQUESTS.labels(endpoint="transaction_flow").inc()
    return get_json(f"{CORRELATOR_URL}/transactions/{transaction_id}/flow")


@app.post("/anomalies/evaluate")
def evaluate(payload: EvaluationRequest) -> dict:
    REQUESTS.labels(endpoint="evaluate").inc()
    return post_json(f"{ANOMALY_ENGINE_URL}/anomalies/evaluate", payload.model_dump())


@app.get("/anomalies/recent")
def recent_anomalies() -> dict:
    REQUESTS.labels(endpoint="recent_anomalies").inc()
    return get_json(f"{ANOMALY_ENGINE_URL}/anomalies/recent?limit=50")


@app.get("/outbox/status")
def outbox_status() -> dict:
    REQUESTS.labels(endpoint="outbox_status").inc()
    return get_json(f"{TRANSACTION_SERVICE_URL}/outbox/status?limit=20")


@app.get("/queues/status")
def queue_status() -> dict:
    REQUESTS.labels(endpoint="queue_status").inc()
    queue = rabbitmq_get(f"/api/queues/%2F/{TRANSACTION_QUEUE}")
    dlq = rabbitmq_get(f"/api/queues/%2F/{TRANSACTION_DLQ}")
    dlq_messages = rabbitmq_post(
        f"/api/queues/%2F/{TRANSACTION_DLQ}/get",
        {"count": 10, "ackmode": "ack_requeue_true", "encoding": "auto", "truncate": 1000},
    ) if dlq else []
    return {
        "transaction_queue": {
            "name": TRANSACTION_QUEUE,
            "messages": queue.get("messages", 0),
            "messages_ready": queue.get("messages_ready", 0),
            "messages_unacknowledged": queue.get("messages_unacknowledged", 0),
            "consumers": queue.get("consumers", 0),
            "arguments": queue.get("arguments", {}),
        },
        "dead_letter_queue": {
            "name": TRANSACTION_DLQ,
            "messages": dlq.get("messages", 0),
            "messages_ready": dlq.get("messages_ready", 0),
            "messages_unacknowledged": dlq.get("messages_unacknowledged", 0),
            "consumers": dlq.get("consumers", 0),
            "sample_messages": dlq_messages if isinstance(dlq_messages, list) else [],
        },
    }


@app.get("/incidents/recent")
def recent_incidents() -> dict:
    REQUESTS.labels(endpoint="recent_incidents").inc()
    return get_json(f"{ANOMALY_ENGINE_URL}/incidents/recent?limit=50")


@app.patch("/incidents/{incident_id}/status")
def update_incident_status(incident_id: str, payload: dict[str, Any]) -> dict:
    REQUESTS.labels(endpoint="update_incident_status").inc()
    return patch_json(f"{ANOMALY_ENGINE_URL}/incidents/{incident_id}/status", payload)


@app.post("/incidents/summarize")
def summarize_incident(payload: dict[str, Any]) -> dict:
    REQUESTS.labels(endpoint="summarize").inc()
    return post_json(f"{LLM_LAYER_URL}/summarize", payload)


@app.post("/incidents/explain")
def explain_incident(payload: dict[str, Any]) -> dict:
    REQUESTS.labels(endpoint="explain").inc()
    return post_json(f"{LLM_LAYER_URL}/explain", payload)


@app.post("/failure-scenarios/external-provider-slowdown")
def external_provider_slowdown() -> dict:
    return post_json(f"{PROVIDER_URL}/failure-mode", {"slowdown_ms": 2500, "outage": False, "error_rate": 0})


@app.post("/failure-scenarios/external-provider-outage")
def external_provider_outage() -> dict:
    return post_json(f"{PROVIDER_URL}/failure-mode", {"outage": True})


@app.post("/failure-scenarios/queue-consumer-crash")
def queue_consumer_crash() -> dict:
    return post_json(f"{WORKER_URL}/failure-mode", {"consumer_crash": True})


@app.post("/failure-scenarios/deployment-regression")
def deployment_regression() -> dict:
    provider_response = post_json(f"{TRANSACTION_SERVICE_URL}/failure-mode", {"deployment_regression": True, "extra_latency_ms": 3500})
    deployment_response = post_json(
        f"{NORMALIZER_URL}/events/deployment",
        {
            "service_name": "transaction-service",
            "version": "demo-regression",
            "environment": "local",
            "status": "succeeded",
            "metadata": {"simulation": True, "expected_effect": "extra latency"},
        },
    )
    return {"transaction_service": provider_response, "deployment_event": deployment_response}


@app.post("/failure-scenarios/infrastructure-failure")
def infrastructure_failure() -> dict:
    return post_json(
        f"{NORMALIZER_URL}/events/infra",
        {
            "resource_type": "container",
            "resource_name": "postgres",
            "severity": "critical",
            "event_name": "cpu_throttle",
            "status": "active",
            "attributes": {"simulation": True, "cpu_throttle_pct": 92},
        },
    )


@app.post("/failure-scenarios/reset")
def reset_failures() -> dict:
    provider = post_json(f"{PROVIDER_URL}/failure-mode", {"slowdown_ms": 0, "outage": False, "error_rate": 0})
    worker = post_json(f"{WORKER_URL}/failure-mode", {"consumer_crash": False, "processing_delay_ms": 0})
    transaction = post_json(f"{TRANSACTION_SERVICE_URL}/failure-mode", {"deployment_regression": False, "extra_latency_ms": 0, "error_rate": 0})
    simulations = post_json(f"{NORMALIZER_URL}/events/simulations/reset", {})
    return {"provider": provider, "worker": worker, "transaction_service": transaction, "simulations": simulations}
