import logging
import os
import time
import uuid
from typing import Optional

import requests
from fastapi import FastAPI, Header, HTTPException, Request
from fastapi.responses import Response
from prometheus_client import CONTENT_TYPE_LATEST, Counter, Histogram, generate_latest
from pydantic import BaseModel, Field

try:
    from opentelemetry import trace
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
    from opentelemetry import metrics
except Exception:  # pragma: no cover - keeps local dev usable without optional deps
    trace = None


SERVICE_NAME = os.getenv("SERVICE_NAME", "api-gateway")
USER_SERVICE_URL = os.getenv("USER_SERVICE_URL", "http://user-service:8080")
TRANSACTION_SERVICE_URL = os.getenv("TRANSACTION_SERVICE_URL", "http://transaction-service:8080")
OTLP_ENDPOINT = os.getenv("OTEL_EXPORTER_OTLP_ENDPOINT", "http://otel-collector:4317")

logging.basicConfig(level=os.getenv("LOG_LEVEL", "INFO"), format="%(asctime)s %(levelname)s %(name)s %(message)s")
logger = logging.getLogger(SERVICE_NAME)

REQUESTS = Counter("api_gateway_requests_total", "Gateway requests", ["route", "method", "status"])
LATENCY = Histogram("api_gateway_request_latency_seconds", "Gateway request latency", ["route"])
DOWNSTREAM = Histogram("api_gateway_downstream_latency_seconds", "Downstream service latency", ["service"])


class CreateTransactionRequest(BaseModel):
    user_id: str = Field(..., min_length=1)
    amount: float = Field(..., gt=0)
    currency: str = Field(default="USD", min_length=3, max_length=3)


class TransactionResponse(BaseModel):
    transaction_id: str
    status: str
    correlation_id: str


def setup_observability(app: FastAPI) -> None:
    if trace is None:
        return

    resource = Resource.create({"service.name": SERVICE_NAME, "deployment.environment": os.getenv("ENVIRONMENT", "local")})
    trace_provider = TracerProvider(resource=resource)
    trace_provider.add_span_processor(BatchSpanProcessor(OTLPSpanExporter(endpoint=OTLP_ENDPOINT, insecure=True)))
    trace.set_tracer_provider(trace_provider)

    metric_reader = PeriodicExportingMetricReader(OTLPMetricExporter(endpoint=OTLP_ENDPOINT, insecure=True))
    metrics.set_meter_provider(MeterProvider(resource=resource, metric_readers=[metric_reader]))

    logger_provider = LoggerProvider(resource=resource)
    logger_provider.add_log_record_processor(BatchLogRecordProcessor(OTLPLogExporter(endpoint=OTLP_ENDPOINT, insecure=True)))
    set_logger_provider(logger_provider)
    logging.getLogger().addHandler(LoggingHandler(level=logging.INFO, logger_provider=logger_provider))

    LoggingInstrumentor().instrument(set_logging_format=True)
    RequestsInstrumentor().instrument()
    FastAPIInstrumentor.instrument_app(app)


app = FastAPI(title="API Gateway", version="0.1.0")
setup_observability(app)


@app.middleware("http")
async def metrics_middleware(request: Request, call_next):
    start = time.perf_counter()
    response = await call_next(request)
    route = request.scope.get("route").path if request.scope.get("route") else request.url.path
    REQUESTS.labels(route=route, method=request.method, status=str(response.status_code)).inc()
    LATENCY.labels(route=route).observe(time.perf_counter() - start)
    return response


def downstream_post(service: str, url: str, payload: dict, correlation_id: str) -> requests.Response:
    start = time.perf_counter()
    try:
        return requests.post(url, json=payload, headers={"x-correlation-id": correlation_id}, timeout=5)
    finally:
        DOWNSTREAM.labels(service=service).observe(time.perf_counter() - start)


@app.get("/health")
def health() -> dict:
    return {"status": "ok", "service": SERVICE_NAME}


@app.get("/metrics")
def metrics_endpoint() -> Response:
    return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)


@app.post("/transactions", response_model=TransactionResponse, status_code=202)
def create_transaction(payload: CreateTransactionRequest, x_correlation_id: Optional[str] = Header(default=None)) -> dict:
    correlation_id = x_correlation_id or str(uuid.uuid4())
    tracer = trace.get_tracer(SERVICE_NAME) if trace else None
    span_cm = tracer.start_as_current_span("gateway.create_transaction") if tracer else None

    if span_cm:
        span_cm.__enter__()
    try:
        logger.info("received transaction request", extra={"correlation_id": correlation_id, "user_id": payload.user_id})
        validation = downstream_post(
            "user-service",
            f"{USER_SERVICE_URL}/users/{payload.user_id}/validate",
            {"correlation_id": correlation_id},
            correlation_id,
        )
        if validation.status_code != 200 or not validation.json().get("valid"):
            raise HTTPException(status_code=403, detail="user validation failed")

        transaction = downstream_post(
            "transaction-service",
            f"{TRANSACTION_SERVICE_URL}/transactions",
            payload.model_dump() | {"correlation_id": correlation_id},
            correlation_id,
        )
        if transaction.status_code >= 400:
            raise HTTPException(status_code=transaction.status_code, detail=transaction.text)
        body = transaction.json()
        return {
            "transaction_id": body["transaction_id"],
            "status": body["status"],
            "correlation_id": correlation_id,
        }
    finally:
        if span_cm:
            span_cm.__exit__(None, None, None)
