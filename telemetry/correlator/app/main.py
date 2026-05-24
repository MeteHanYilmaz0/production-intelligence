import os
from datetime import date, datetime
from decimal import Decimal
from uuid import UUID

import psycopg
from fastapi import FastAPI, HTTPException, Query
from fastapi.responses import Response
from prometheus_client import CONTENT_TYPE_LATEST, Counter, generate_latest
from psycopg.rows import dict_row

try:
    from opentelemetry import trace
    from opentelemetry.exporter.otlp.proto.grpc.trace_exporter import OTLPSpanExporter
    from opentelemetry.instrumentation.fastapi import FastAPIInstrumentor
    from opentelemetry.sdk.resources import Resource
    from opentelemetry.sdk.trace import TracerProvider
    from opentelemetry.sdk.trace.export import BatchSpanProcessor
except Exception:  # pragma: no cover
    trace = None


SERVICE_NAME = os.getenv("SERVICE_NAME", "telemetry-correlator")
DATABASE_URL = os.getenv("DATABASE_URL", "postgresql://postgres:postgres@postgres:5432/production_intelligence")
OTLP_ENDPOINT = os.getenv("OTEL_EXPORTER_OTLP_ENDPOINT", "http://otel-collector:4317")

RECONSTRUCTIONS = Counter("telemetry_correlator_reconstructions_total", "Transaction reconstructions")


def setup_observability(app: FastAPI) -> None:
    if trace is None:
        return
    resource = Resource.create({"service.name": SERVICE_NAME})
    provider = TracerProvider(resource=resource)
    provider.add_span_processor(BatchSpanProcessor(OTLPSpanExporter(endpoint=OTLP_ENDPOINT, insecure=True)))
    trace.set_tracer_provider(provider)
    FastAPIInstrumentor.instrument_app(app)


def connection():
    return psycopg.connect(DATABASE_URL, row_factory=dict_row)


def jsonable(value):
    if isinstance(value, (datetime, date)):
        return value.isoformat()
    if isinstance(value, Decimal):
        return float(value)
    if isinstance(value, UUID):
        return str(value)
    if isinstance(value, list):
        return [jsonable(item) for item in value]
    if isinstance(value, dict):
        return {key: jsonable(item) for key, item in value.items()}
    return value


def build_flow(transaction: dict, events: list[dict]) -> dict:
    ordered = [jsonable(dict(event)) for event in events]
    RECONSTRUCTIONS.inc()
    return {
        "transaction": jsonable(transaction),
        "flow": ordered,
        "services": sorted({event["service_name"] for event in ordered}),
        "dependencies": [event for event in ordered if event.get("dependency")],
        "start_time": ordered[0]["created_at"] if ordered else None,
        "end_time": ordered[-1]["created_at"] if ordered else None,
    }


app = FastAPI(title="Telemetry Correlator", version="0.1.0")
setup_observability(app)


@app.get("/health")
def health() -> dict:
    return {"status": "ok", "service": SERVICE_NAME}


@app.get("/metrics")
def metrics_endpoint() -> Response:
    return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)


@app.get("/transactions/{transaction_id}/flow")
def transaction_flow(transaction_id: str) -> dict:
    with connection() as conn:
        transaction = conn.execute("SELECT * FROM transactions WHERE id = %s", (transaction_id,)).fetchone()
        if transaction is None:
            raise HTTPException(status_code=404, detail="transaction not found")
        events = conn.execute(
            "SELECT * FROM transaction_events WHERE transaction_id = %s ORDER BY created_at ASC, id ASC",
            (transaction_id,),
        ).fetchall()
    return build_flow(dict(transaction), events)


@app.get("/transactions/recent/flows")
def recent_flows(limit: int = Query(default=20, ge=1, le=200)) -> dict:
    with connection() as conn:
        transactions = conn.execute(
            "SELECT * FROM transactions ORDER BY created_at DESC LIMIT %s",
            (limit,),
        ).fetchall()
        flows = []
        for transaction in transactions:
            events = conn.execute(
                "SELECT * FROM transaction_events WHERE transaction_id = %s ORDER BY created_at ASC, id ASC",
                (transaction["id"],),
            ).fetchall()
            flows.append(build_flow(dict(transaction), events))
    return {"flows": flows}
