import logging
import os
import random
import time

from fastapi import FastAPI, HTTPException, Request
from fastapi.responses import Response
from prometheus_client import CONTENT_TYPE_LATEST, Counter, Histogram, generate_latest
from pydantic import BaseModel, Field

try:
    from opentelemetry import metrics, trace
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


SERVICE_NAME = os.getenv("SERVICE_NAME", "external-provider-mock")
OTLP_ENDPOINT = os.getenv("OTEL_EXPORTER_OTLP_ENDPOINT", "http://otel-collector:4317")

logging.basicConfig(level=os.getenv("LOG_LEVEL", "INFO"), format="%(asctime)s %(levelname)s %(name)s %(message)s")
logger = logging.getLogger(SERVICE_NAME)

REQUESTS = Counter("external_provider_requests_total", "Provider requests", ["route", "status"])
LATENCY = Histogram("external_provider_latency_seconds", "Provider latency", ["route"])

failure_mode = {
    "outage": os.getenv("PROVIDER_OUTAGE", "false").lower() == "true",
    "slowdown_ms": int(os.getenv("PROVIDER_SLOWDOWN_MS", "0")),
    "error_rate": float(os.getenv("PROVIDER_ERROR_RATE", "0")),
}


class ProviderRequest(BaseModel):
    transaction_id: str
    amount: float
    currency: str
    correlation_id: str


class FailureMode(BaseModel):
    outage: bool | None = None
    slowdown_ms: int | None = Field(default=None, ge=0, le=60000)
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


app = FastAPI(title="External Provider Mock", version="0.1.0")
setup_observability(app)


@app.middleware("http")
async def metrics_middleware(request: Request, call_next):
    start = time.perf_counter()
    response = await call_next(request)
    route = request.scope.get("route").path if request.scope.get("route") else request.url.path
    REQUESTS.labels(route=route, status=str(response.status_code)).inc()
    LATENCY.labels(route=route).observe(time.perf_counter() - start)
    return response


@app.get("/health")
def health() -> dict:
    return {"status": "ok", "service": SERVICE_NAME, "failure_mode": failure_mode}


@app.get("/metrics")
def metrics_endpoint() -> Response:
    return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)


@app.post("/failure-mode")
def configure_failure_mode(payload: FailureMode) -> dict:
    updates = payload.model_dump(exclude_unset=True)
    failure_mode.update(updates)
    logger.warning("updated provider failure mode", extra=updates)
    return {"failure_mode": failure_mode}


@app.post("/provider/process")
def process_transaction(payload: ProviderRequest) -> dict:
    if failure_mode["slowdown_ms"]:
        time.sleep(failure_mode["slowdown_ms"] / 1000)
    if failure_mode["outage"] or random.random() < failure_mode["error_rate"]:
        logger.error("provider unavailable", extra={"transaction_id": payload.transaction_id, "correlation_id": payload.correlation_id})
        raise HTTPException(status_code=503, detail="external provider unavailable")
    logger.info("provider processed transaction", extra={"transaction_id": payload.transaction_id, "correlation_id": payload.correlation_id})
    return {
        "provider_reference": f"prov-{payload.transaction_id[:8]}",
        "status": "APPROVED",
        "transaction_id": payload.transaction_id,
    }
