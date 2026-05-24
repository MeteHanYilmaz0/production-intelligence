import json
import logging
import os
import threading
import time

import pika
import requests
from fastapi import FastAPI, Request
from fastapi.responses import Response
from prometheus_client import CONTENT_TYPE_LATEST, Counter, Gauge, Histogram, generate_latest
from pydantic import BaseModel, Field

try:
    from opentelemetry import metrics, propagate, trace
    from opentelemetry.exporter.otlp.proto.grpc._log_exporter import OTLPLogExporter
    from opentelemetry.exporter.otlp.proto.grpc.metric_exporter import OTLPMetricExporter
    from opentelemetry.exporter.otlp.proto.grpc.trace_exporter import OTLPSpanExporter
    from opentelemetry.instrumentation.fastapi import FastAPIInstrumentor
    from opentelemetry.instrumentation.logging import LoggingInstrumentor
    from opentelemetry.instrumentation.requests import RequestsInstrumentor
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


SERVICE_NAME = os.getenv("SERVICE_NAME", "integration-worker")
RABBITMQ_URL = os.getenv("RABBITMQ_URL", "amqp://guest:guest@rabbitmq:5672/%2F")
EXCHANGE = os.getenv("TRANSACTION_EXCHANGE", "transactions")
ROUTING_KEY = os.getenv("TRANSACTION_CREATED_ROUTING_KEY", "transaction.created")
QUEUE = os.getenv("TRANSACTION_QUEUE", "integration.transaction.created")
DLX = os.getenv("TRANSACTION_DLX", "transactions.dlx")
DLQ = os.getenv("TRANSACTION_DLQ", "integration.transaction.created.dlq")
PROVIDER_URL = os.getenv("EXTERNAL_PROVIDER_URL", "http://external-provider-mock:8080")
TRANSACTION_SERVICE_URL = os.getenv("TRANSACTION_SERVICE_URL", "http://transaction-service:8080")
OTLP_ENDPOINT = os.getenv("OTEL_EXPORTER_OTLP_ENDPOINT", "http://otel-collector:4317")
MAX_RETRY_ATTEMPTS = int(os.getenv("WORKER_MAX_RETRY_ATTEMPTS", "3"))
RETRY_BACKOFF_SECONDS = float(os.getenv("WORKER_RETRY_BACKOFF_SECONDS", "1"))

logging.basicConfig(level=os.getenv("LOG_LEVEL", "INFO"), format="%(asctime)s %(levelname)s %(name)s %(message)s")
logger = logging.getLogger(SERVICE_NAME)

REQUESTS = Counter("integration_worker_http_requests_total", "Worker control-plane HTTP requests", ["route", "status"])
PROCESSED = Counter("integration_worker_messages_processed_total", "Processed transaction messages", ["status"])
PROCESS_LATENCY = Histogram("integration_worker_processing_latency_seconds", "End-to-end worker processing latency")
WORKER_UP = Gauge("integration_worker_consumer_up", "Consumer loop status")
RETRY_ATTEMPTS: dict[str, int] = {}

failure_mode = {
    "consumer_crash": os.getenv("CONSUMER_CRASH", "false").lower() == "true",
    "processing_delay_ms": int(os.getenv("WORKER_PROCESSING_DELAY_MS", "0")),
}


class FailureMode(BaseModel):
    consumer_crash: bool | None = None
    processing_delay_ms: int | None = Field(default=None, ge=0, le=60000)


class RetryableProcessingError(Exception):
    pass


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
    RequestsInstrumentor().instrument()
    FastAPIInstrumentor.instrument_app(app)


def update_transaction_status(transaction_id: str, status: str, correlation_id: str, provider_reference: str | None = None, error_message: str | None = None) -> None:
    requests.patch(
        f"{TRANSACTION_SERVICE_URL}/transactions/{transaction_id}/status",
        json={
            "status": status,
            "provider_reference": provider_reference,
            "correlation_id": correlation_id,
            "error_message": error_message,
        },
        headers={"x-correlation-id": correlation_id},
        timeout=5,
    ).raise_for_status()


def get_transaction(transaction_id: str) -> dict:
    response = requests.get(f"{TRANSACTION_SERVICE_URL}/transactions/{transaction_id}", timeout=5)
    response.raise_for_status()
    return response.json()


def current_span_ids() -> tuple[str | None, str | None]:
    if not trace:
        return None, None
    span = trace.get_current_span()
    context = span.get_span_context()
    if not context.is_valid:
        return None, None
    return format(context.trace_id, "032x"), format(context.span_id, "016x")


def append_transaction_event(
    transaction_id: str,
    event_type: str,
    status: str,
    correlation_id: str,
    dependency: str | None = None,
    latency_ms: float | None = None,
    payload: dict | None = None,
) -> None:
    trace_id, span_id = current_span_ids()
    requests.post(
        f"{TRANSACTION_SERVICE_URL}/transactions/{transaction_id}/events",
        json={
            "event_type": event_type,
            "service_name": SERVICE_NAME,
            "dependency": dependency,
            "status": status,
            "latency_ms": latency_ms,
            "trace_id": trace_id,
            "span_id": span_id,
            "correlation_id": correlation_id,
            "payload": payload or {},
        },
        headers={"x-correlation-id": correlation_id},
        timeout=5,
    ).raise_for_status()


def process_message(body: bytes, retry_count: int) -> None:
    message = json.loads(body.decode("utf-8"))
    context = propagate.extract(message.get("trace_context", {})) if trace else None
    tracer = trace.get_tracer(SERVICE_NAME) if trace else None
    span_cm = tracer.start_as_current_span("worker.consume.transaction_created", context=context) if tracer else None
    start = time.perf_counter()
    if span_cm:
        span_cm.__enter__()
    try:
        current_transaction = get_transaction(message["transaction_id"])
        if current_transaction.get("status") in ("COMPLETED", "FAILED"):
            append_transaction_event(
                message["transaction_id"],
                "worker.duplicate_ignored",
                "OK",
                message["correlation_id"],
                dependency=QUEUE,
                payload={"status": current_transaction.get("status"), "retry_count": retry_count},
            )
            return

        if failure_mode["consumer_crash"]:
            raise RuntimeError("simulated queue consumer crash")
        if failure_mode["processing_delay_ms"]:
            time.sleep(failure_mode["processing_delay_ms"] / 1000)

        append_transaction_event(
            message["transaction_id"],
            "queue.consumed",
            "OK",
            message["correlation_id"],
            dependency=QUEUE,
            payload={"routing_key": ROUTING_KEY, "retry_count": retry_count},
        )
        provider_start = time.perf_counter()
        response = requests.post(
            f"{PROVIDER_URL}/provider/process",
            json={
                "transaction_id": message["transaction_id"],
                "amount": message["amount"],
                "currency": message["currency"],
                "correlation_id": message["correlation_id"],
            },
            headers={"x-correlation-id": message["correlation_id"]},
            timeout=10,
        )
        provider_latency_ms = (time.perf_counter() - provider_start) * 1000
        if response.status_code >= 400:
            append_transaction_event(
                message["transaction_id"],
                "external_provider.call",
                "ERROR",
                message["correlation_id"],
                dependency="external-provider-mock",
                latency_ms=provider_latency_ms,
                payload={"status_code": response.status_code, "body": response.text[:500], "retry_count": retry_count},
            )
            PROCESSED.labels(status="failed").inc()
            raise RetryableProcessingError(response.text)
        provider_body = response.json()
        append_transaction_event(
            message["transaction_id"],
            "external_provider.call",
            "OK",
            message["correlation_id"],
            dependency="external-provider-mock",
            latency_ms=provider_latency_ms,
            payload={
                "status_code": response.status_code,
                "provider_reference": provider_body.get("provider_reference"),
                "retry_count": retry_count,
            },
        )
        update_transaction_status(
            message["transaction_id"],
            "COMPLETED",
            message["correlation_id"],
            provider_reference=provider_body.get("provider_reference"),
        )
        PROCESSED.labels(status="completed").inc()
    finally:
        PROCESS_LATENCY.observe(time.perf_counter() - start)
        if span_cm:
            span_cm.__exit__(None, None, None)


def message_key(properties, body: bytes) -> str:
    if getattr(properties, "message_id", None):
        return properties.message_id
    try:
        return json.loads(body.decode("utf-8")).get("transaction_id", str(hash(body)))
    except Exception:
        return str(hash(body))


def mark_retry_exhausted(body: bytes, error: str, retry_count: int) -> None:
    try:
        message = json.loads(body.decode("utf-8"))
        append_transaction_event(
            message["transaction_id"],
            "queue.retry_exhausted",
            "ERROR",
            message["correlation_id"],
            dependency=DLQ,
            payload={"retry_count": retry_count, "error": error[:500]},
        )
        update_transaction_status(
            message["transaction_id"],
            "FAILED",
            message["correlation_id"],
            error_message=f"retry exhausted: {error[:500]}",
        )
    except Exception:
        logger.exception("failed to mark retry exhausted")


def consume_forever() -> None:
    while True:
        try:
            parameters = pika.URLParameters(RABBITMQ_URL)
            connection = pika.BlockingConnection(parameters)
            channel = connection.channel()
            channel.exchange_declare(exchange=EXCHANGE, exchange_type="topic", durable=True)
            channel.exchange_declare(exchange=DLX, exchange_type="topic", durable=True)
            channel.queue_declare(queue=DLQ, durable=True)
            channel.queue_bind(queue=DLQ, exchange=DLX, routing_key=f"{ROUTING_KEY}.dlq")
            try:
                channel.queue_declare(
                    queue=QUEUE,
                    durable=True,
                    arguments={
                        "x-dead-letter-exchange": DLX,
                        "x-dead-letter-routing-key": f"{ROUTING_KEY}.dlq",
                    },
                )
            except pika.exceptions.ChannelClosedByBroker:
                logger.warning("queue exists without DLQ arguments; using existing queue declaration", extra={"queue": QUEUE})
                connection.close()
                connection = pika.BlockingConnection(parameters)
                channel = connection.channel()
                channel.exchange_declare(exchange=EXCHANGE, exchange_type="topic", durable=True)
                channel.exchange_declare(exchange=DLX, exchange_type="topic", durable=True)
                channel.queue_declare(queue=DLQ, durable=True)
                channel.queue_bind(queue=DLQ, exchange=DLX, routing_key=f"{ROUTING_KEY}.dlq")
                channel.queue_declare(queue=QUEUE, durable=True)
            channel.queue_bind(queue=QUEUE, exchange=EXCHANGE, routing_key=ROUTING_KEY)
            channel.basic_qos(prefetch_count=10)
            WORKER_UP.set(1)

            def callback(ch, method, _properties, body):
                key = message_key(_properties, body)
                retry_count = RETRY_ATTEMPTS.get(key, 0)
                try:
                    process_message(body, retry_count)
                    ch.basic_ack(delivery_tag=method.delivery_tag)
                    RETRY_ATTEMPTS.pop(key, None)
                except RetryableProcessingError as exc:
                    next_retry_count = retry_count + 1
                    if next_retry_count >= MAX_RETRY_ATTEMPTS:
                        mark_retry_exhausted(body, str(exc), next_retry_count)
                        ch.basic_nack(delivery_tag=method.delivery_tag, requeue=False)
                        RETRY_ATTEMPTS.pop(key, None)
                    else:
                        RETRY_ATTEMPTS[key] = next_retry_count
                        time.sleep(RETRY_BACKOFF_SECONDS * next_retry_count)
                        ch.basic_nack(delivery_tag=method.delivery_tag, requeue=True)
                except Exception as exc:
                    logger.exception("failed to process queue message", extra={"error": str(exc)})
                    PROCESSED.labels(status="error").inc()
                    next_retry_count = retry_count + 1
                    if failure_mode["consumer_crash"]:
                        ch.basic_nack(delivery_tag=method.delivery_tag, requeue=False)
                    elif next_retry_count >= MAX_RETRY_ATTEMPTS:
                        mark_retry_exhausted(body, str(exc), next_retry_count)
                        ch.basic_nack(delivery_tag=method.delivery_tag, requeue=False)
                        RETRY_ATTEMPTS.pop(key, None)
                    else:
                        RETRY_ATTEMPTS[key] = next_retry_count
                        time.sleep(RETRY_BACKOFF_SECONDS * next_retry_count)
                        ch.basic_nack(delivery_tag=method.delivery_tag, requeue=True)
                    if failure_mode["consumer_crash"]:
                        os._exit(2)

            channel.basic_consume(queue=QUEUE, on_message_callback=callback)
            logger.info("integration worker consuming", extra={"queue": QUEUE})
            channel.start_consuming()
        except Exception:
            WORKER_UP.set(0)
            logger.exception("consumer loop unavailable; retrying")
            time.sleep(5)


app = FastAPI(title="Integration Worker", version="0.1.0")
setup_observability(app)


@app.on_event("startup")
def start_consumer() -> None:
    thread = threading.Thread(target=consume_forever, daemon=True)
    thread.start()


@app.middleware("http")
async def metrics_middleware(request: Request, call_next):
    response = await call_next(request)
    route = request.scope.get("route").path if request.scope.get("route") else request.url.path
    REQUESTS.labels(route=route, status=str(response.status_code)).inc()
    return response


@app.get("/health")
def health() -> dict:
    return {"status": "ok", "service": SERVICE_NAME, "failure_mode": failure_mode}


@app.get("/metrics")
def metrics_endpoint() -> Response:
    return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)


@app.post("/failure-mode")
def configure_failure_mode(payload: FailureMode) -> dict:
    failure_mode.update(payload.model_dump(exclude_unset=True))
    return {"failure_mode": failure_mode}
