import json
import logging
import os
import threading
import time
import uuid
from datetime import UTC, datetime
from decimal import Decimal

import pika
import psycopg
from fastapi import FastAPI, HTTPException, Query, Request
from fastapi.responses import Response
from prometheus_client import CONTENT_TYPE_LATEST, Counter, Gauge, Histogram, generate_latest
from psycopg.rows import dict_row
from psycopg.types.json import Jsonb
from pydantic import BaseModel, Field

try:
    from opentelemetry import metrics, propagate, trace
    from opentelemetry.exporter.otlp.proto.grpc._log_exporter import OTLPLogExporter
    from opentelemetry.exporter.otlp.proto.grpc.metric_exporter import OTLPMetricExporter
    from opentelemetry.exporter.otlp.proto.grpc.trace_exporter import OTLPSpanExporter
    from opentelemetry.instrumentation.fastapi import FastAPIInstrumentor
    from opentelemetry.instrumentation.logging import LoggingInstrumentor
    from opentelemetry.sdk._logs import LoggerProvider, LoggingHandler
    from opentelemetry.sdk._logs.export import BatchLogRecordProcessor
    from opentelemetry.sdk.metrics import MeterProvider
    from opentelemetry.sdk.metrics.export import PeriodicExportingMetricReader
    from opentelemetry.sdk.resources import Resource
    from opentelemetry.sdk.trace import TracerProvider
    from opentelemetry.sdk.trace.export import BatchSpanProcessor
    from opentelemetry._logs import set_logger_provider
except Exception:  # pragma: no cover
    trace = None


SERVICE_NAME = os.getenv("SERVICE_NAME", "transaction-service")
DATABASE_URL = os.getenv("DATABASE_URL", "postgresql://postgres:postgres@postgres:5432/production_intelligence")
RABBITMQ_URL = os.getenv("RABBITMQ_URL", "amqp://guest:guest@rabbitmq:5672/%2F")
OTLP_ENDPOINT = os.getenv("OTEL_EXPORTER_OTLP_ENDPOINT", "http://otel-collector:4317")
EXCHANGE = os.getenv("TRANSACTION_EXCHANGE", "transactions")
ROUTING_KEY = os.getenv("TRANSACTION_CREATED_ROUTING_KEY", "transaction.created")
OUTBOX_POLL_INTERVAL_SECONDS = float(os.getenv("OUTBOX_POLL_INTERVAL_SECONDS", "2"))
OUTBOX_MAX_ATTEMPTS = int(os.getenv("OUTBOX_MAX_ATTEMPTS", "5"))

logging.basicConfig(level=os.getenv("LOG_LEVEL", "INFO"), format="%(asctime)s %(levelname)s %(name)s %(message)s")
logger = logging.getLogger(SERVICE_NAME)

REQUESTS = Counter("transaction_service_requests_total", "Transaction service requests", ["route", "method", "status"])
LATENCY = Histogram("transaction_service_request_latency_seconds", "Transaction service request latency", ["route"])
PUBLISHED = Counter("transaction_events_published_total", "Published transaction queue events")
OUTBOX_EVENTS = Gauge("transaction_outbox_events", "Outbox events by status", ["status"])

failure_mode = {
    "deployment_regression": False,
    "extra_latency_ms": 0,
    "error_rate": 0.0,
}


class CreateTransactionRequest(BaseModel):
    user_id: str
    amount: float = Field(..., gt=0)
    currency: str = Field(default="USD", min_length=3, max_length=3)
    correlation_id: str


class UpdateStatusRequest(BaseModel):
    status: str
    provider_reference: str | None = None
    correlation_id: str | None = None
    error_message: str | None = None


class RecordEventRequest(BaseModel):
    event_type: str
    service_name: str = SERVICE_NAME
    dependency: str | None = None
    status: str = "OK"
    latency_ms: float | None = None
    trace_id: str | None = None
    span_id: str | None = None
    correlation_id: str | None = None
    payload: dict = Field(default_factory=dict)


class FailureMode(BaseModel):
    deployment_regression: bool | None = None
    extra_latency_ms: int | None = Field(default=None, ge=0, le=60000)
    error_rate: float | None = Field(default=None, ge=0, le=1)


def setup_observability(app: FastAPI) -> None:
    if trace is None:
        return
    resource = Resource.create({"service.name": SERVICE_NAME, "deployment.environment": os.getenv("ENVIRONMENT", "local")})
    provider = TracerProvider(resource=resource)
    provider.add_span_processor(BatchSpanProcessor(OTLPSpanExporter(endpoint=OTLP_ENDPOINT, insecure=True)))
    trace.set_tracer_provider(provider)
    metrics.set_meter_provider(MeterProvider(resource=resource, metric_readers=[
        PeriodicExportingMetricReader(OTLPMetricExporter(endpoint=OTLP_ENDPOINT, insecure=True))
    ]))
    logger_provider = LoggerProvider(resource=resource)
    logger_provider.add_log_record_processor(BatchLogRecordProcessor(OTLPLogExporter(endpoint=OTLP_ENDPOINT, insecure=True)))
    set_logger_provider(logger_provider)
    logging.getLogger().addHandler(LoggingHandler(level=logging.INFO, logger_provider=logger_provider))
    LoggingInstrumentor().instrument(set_logging_format=True)
    FastAPIInstrumentor.instrument_app(app)


def connection():
    return psycopg.connect(DATABASE_URL, row_factory=dict_row)


def jsonable(value):
    if isinstance(value, datetime):
        return value.isoformat()
    if isinstance(value, Decimal):
        return float(value)
    if isinstance(value, uuid.UUID):
        return str(value)
    if isinstance(value, list):
        return [jsonable(item) for item in value]
    if isinstance(value, dict):
        return {key: jsonable(item) for key, item in value.items()}
    return value


def ensure_outbox_schema() -> None:
    with connection() as conn:
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS outbox_events (
                id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
                aggregate_type TEXT NOT NULL,
                aggregate_id UUID NOT NULL,
                event_type TEXT NOT NULL,
                exchange TEXT NOT NULL,
                routing_key TEXT NOT NULL,
                payload JSONB NOT NULL,
                correlation_id TEXT,
                status TEXT NOT NULL DEFAULT 'pending' CHECK (status IN ('pending', 'published', 'failed')),
                attempts INTEGER NOT NULL DEFAULT 0,
                last_error TEXT,
                published_at TIMESTAMPTZ,
                created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
            )
            """
        )
        conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_outbox_events_status_created ON outbox_events(status, created_at)"
        )
        conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_outbox_events_aggregate ON outbox_events(aggregate_type, aggregate_id)"
        )
        conn.commit()


def record_event(
    conn,
    transaction_id: str,
    event_type: str,
    status: str,
    correlation_id: str | None,
    payload: dict | None = None,
    service_name: str = SERVICE_NAME,
    dependency: str | None = None,
    latency_ms: float | None = None,
    trace_id: str | None = None,
    span_id: str | None = None,
) -> None:
    conn.execute(
        """
        INSERT INTO transaction_events
            (transaction_id, event_type, service_name, dependency, status, latency_ms, trace_id, span_id, correlation_id, payload)
        VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
        """,
        (
            transaction_id,
            event_type,
            service_name,
            dependency,
            status,
            latency_ms,
            trace_id,
            span_id,
            correlation_id,
            Jsonb(payload or {}),
        ),
    )


def publish_transaction_created(payload: dict) -> None:
    parameters = pika.URLParameters(RABBITMQ_URL)
    conn = pika.BlockingConnection(parameters)
    try:
        channel = conn.channel()
        channel.exchange_declare(exchange=EXCHANGE, exchange_type="topic", durable=True)
        channel.basic_publish(
            exchange=EXCHANGE,
            routing_key=ROUTING_KEY,
            body=json.dumps(payload).encode("utf-8"),
            properties=pika.BasicProperties(content_type="application/json", delivery_mode=2),
        )
        PUBLISHED.inc()
    finally:
        conn.close()


def enqueue_outbox_event(conn, transaction_id: str, payload: dict, correlation_id: str) -> None:
    conn.execute(
        """
        INSERT INTO outbox_events
            (aggregate_type, aggregate_id, event_type, exchange, routing_key, payload, correlation_id)
        VALUES ('transaction', %s, 'transaction.created', %s, %s, %s, %s)
        """,
        (transaction_id, EXCHANGE, ROUTING_KEY, Jsonb(payload), correlation_id),
    )


def publish_outbox_row(row: dict) -> None:
    parameters = pika.URLParameters(RABBITMQ_URL)
    conn = pika.BlockingConnection(parameters)
    try:
        channel = conn.channel()
        channel.exchange_declare(exchange=row["exchange"], exchange_type="topic", durable=True)
        channel.basic_publish(
            exchange=row["exchange"],
            routing_key=row["routing_key"],
            body=json.dumps(row["payload"]).encode("utf-8"),
            properties=pika.BasicProperties(
                content_type="application/json",
                delivery_mode=2,
                message_id=str(row["aggregate_id"]),
                headers={
                    "outbox_event_id": str(row["id"]),
                    "retry_count": row["attempts"],
                },
            ),
        )
        PUBLISHED.inc()
    finally:
        conn.close()


def publish_pending_outbox_once() -> int:
    published_count = 0
    with connection() as conn:
        with conn.transaction():
            rows = conn.execute(
                """
                SELECT *
                FROM outbox_events
                WHERE status IN ('pending', 'failed')
                  AND attempts < %s
                ORDER BY created_at ASC
                LIMIT 20
                FOR UPDATE SKIP LOCKED
                """,
                (OUTBOX_MAX_ATTEMPTS,),
            ).fetchall()
            for row in rows:
                try:
                    publish_outbox_row(row)
                    conn.execute(
                        """
                        UPDATE outbox_events
                        SET status = 'published', attempts = attempts + 1,
                            last_error = NULL, published_at = NOW(), updated_at = NOW()
                        WHERE id = %s
                        """,
                        (row["id"],),
                    )
                    event_payload = dict(row["payload"])
                    event_payload["outbox_event_id"] = str(row["id"])
                    record_event(
                        conn,
                        str(row["aggregate_id"]),
                        "queue.published",
                        "OK",
                        row["correlation_id"],
                        event_payload,
                        service_name=SERVICE_NAME,
                    )
                    published_count += 1
                except Exception as exc:
                    logger.exception("failed to publish outbox event", extra={"outbox_event_id": str(row["id"])})
                    conn.execute(
                        """
                        UPDATE outbox_events
                        SET status = 'failed', attempts = attempts + 1,
                            last_error = %s, updated_at = NOW()
                        WHERE id = %s
                        """,
                        (str(exc), row["id"]),
                    )
    return published_count


def publish_outbox_forever() -> None:
    while True:
        try:
            publish_pending_outbox_once()
        except Exception:
            logger.exception("outbox publisher loop failed")
        time.sleep(OUTBOX_POLL_INTERVAL_SECONDS)


app = FastAPI(title="Transaction Service", version="0.1.0")
setup_observability(app)


@app.on_event("startup")
def start_outbox_publisher() -> None:
    ensure_outbox_schema()
    thread = threading.Thread(target=publish_outbox_forever, daemon=True)
    thread.start()


@app.middleware("http")
async def metrics_middleware(request: Request, call_next):
    start = time.perf_counter()
    response = await call_next(request)
    route = request.scope.get("route").path if request.scope.get("route") else request.url.path
    REQUESTS.labels(route=route, method=request.method, status=str(response.status_code)).inc()
    LATENCY.labels(route=route).observe(time.perf_counter() - start)
    return response


@app.get("/health")
def health() -> dict:
    return {"status": "ok", "service": SERVICE_NAME, "failure_mode": failure_mode}


@app.get("/metrics")
def metrics_endpoint() -> Response:
    return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)


@app.get("/outbox/status")
def outbox_status(limit: int = Query(default=20, ge=1, le=100)) -> dict:
    with connection() as conn:
        rows = conn.execute(
            """
            SELECT status, COUNT(*) AS count
            FROM outbox_events
            GROUP BY status
            """
        ).fetchall()
        counts = {"pending": 0, "published": 0, "failed": 0}
        for row in rows:
            counts[row["status"]] = int(row["count"])
            OUTBOX_EVENTS.labels(status=row["status"]).set(int(row["count"]))
        recent = conn.execute(
            """
            SELECT id, aggregate_type, aggregate_id, event_type, routing_key, status,
                   attempts, last_error, correlation_id, created_at, updated_at, published_at
            FROM outbox_events
            ORDER BY created_at DESC
            LIMIT %s
            """,
            (limit,),
        ).fetchall()
    return {"counts": counts, "recent": [jsonable(dict(row)) for row in recent]}


@app.post("/failure-mode")
def configure_failure_mode(payload: FailureMode) -> dict:
    updates = payload.model_dump(exclude_unset=True)
    failure_mode.update(updates)
    return {"failure_mode": failure_mode}


@app.post("/transactions", status_code=201)
def create_transaction(payload: CreateTransactionRequest) -> dict:
    now = datetime.now(UTC)
    if failure_mode["deployment_regression"] or failure_mode["extra_latency_ms"]:
        time.sleep(max(failure_mode["extra_latency_ms"], 750 if failure_mode["deployment_regression"] else 0) / 1000)

    transaction_id = str(uuid.uuid4())
    trace_context = {}
    if trace:
        propagate.inject(trace_context)
    queue_message = {
        "schema_version": "1.0",
        "event_type": "transaction.created",
        "transaction_id": transaction_id,
        "user_id": payload.user_id,
        "amount": payload.amount,
        "currency": payload.currency,
        "correlation_id": payload.correlation_id,
        "created_at": now.isoformat(),
        "trace_context": trace_context,
    }

    with connection() as conn:
        with conn.transaction():
            conn.execute(
                """
                INSERT INTO transactions
                    (id, user_id, amount, currency, status, correlation_id, created_at, updated_at)
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
                """,
                (transaction_id, payload.user_id, payload.amount, payload.currency, "PENDING", payload.correlation_id, now, now),
            )
            record_event(conn, transaction_id, "transaction.persisted", "OK", payload.correlation_id, payload.model_dump())
            enqueue_outbox_event(conn, transaction_id, queue_message, payload.correlation_id)
            record_event(conn, transaction_id, "outbox.enqueued", "OK", payload.correlation_id, queue_message)

    logger.info("created transaction", extra={"transaction_id": transaction_id, "correlation_id": payload.correlation_id})
    return {"transaction_id": transaction_id, "status": "PENDING", "correlation_id": payload.correlation_id}


@app.get("/transactions/{transaction_id}")
def get_transaction(transaction_id: str) -> dict:
    with connection() as conn:
        row = conn.execute("SELECT * FROM transactions WHERE id = %s", (transaction_id,)).fetchone()
        if row is None:
            raise HTTPException(status_code=404, detail="transaction not found")
        return dict(row)


@app.patch("/transactions/{transaction_id}/status")
def update_status(transaction_id: str, payload: UpdateStatusRequest) -> dict:
    with connection() as conn:
        with conn.transaction():
            row = conn.execute(
                """
                UPDATE transactions
                SET status = %s, provider_reference = COALESCE(%s, provider_reference),
                    error_message = %s, updated_at = NOW()
                WHERE id = %s
                RETURNING *
                """,
                (payload.status, payload.provider_reference, payload.error_message, transaction_id),
            ).fetchone()
            if row is None:
                raise HTTPException(status_code=404, detail="transaction not found")
            record_event(conn, transaction_id, "transaction.status_updated", payload.status, payload.correlation_id, payload.model_dump())
            return dict(row)


@app.post("/transactions/{transaction_id}/events", status_code=202)
def append_transaction_event(transaction_id: str, payload: RecordEventRequest) -> dict:
    with connection() as conn:
        exists = conn.execute("SELECT 1 FROM transactions WHERE id = %s", (transaction_id,)).fetchone()
        if exists is None:
            raise HTTPException(status_code=404, detail="transaction not found")
        record_event(
            conn,
            transaction_id,
            payload.event_type,
            payload.status,
            payload.correlation_id,
            payload.payload,
            service_name=payload.service_name,
            dependency=payload.dependency,
            latency_ms=payload.latency_ms,
            trace_id=payload.trace_id,
            span_id=payload.span_id,
        )
        conn.commit()
    return {"accepted": True}
