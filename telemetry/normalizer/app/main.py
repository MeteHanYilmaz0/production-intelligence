import os
from datetime import UTC, datetime
from decimal import Decimal
from typing import Any, Literal
from uuid import UUID

import psycopg
from fastapi import FastAPI, HTTPException, Request
from fastapi.responses import Response
from google.protobuf.json_format import MessageToDict
from opentelemetry.proto.collector.logs.v1.logs_service_pb2 import ExportLogsServiceRequest
from opentelemetry.proto.collector.trace.v1.trace_service_pb2 import ExportTraceServiceRequest
from prometheus_client import CONTENT_TYPE_LATEST, Counter, generate_latest
from psycopg.rows import dict_row
from psycopg.types.json import Jsonb
from pydantic import BaseModel, Field

try:
    from opentelemetry import trace
    from opentelemetry.exporter.otlp.proto.grpc.trace_exporter import OTLPSpanExporter
    from opentelemetry.instrumentation.fastapi import FastAPIInstrumentor
    from opentelemetry.sdk.resources import Resource
    from opentelemetry.sdk.trace import TracerProvider
    from opentelemetry.sdk.trace.export import BatchSpanProcessor
except Exception:  # pragma: no cover
    trace = None


SERVICE_NAME = os.getenv("SERVICE_NAME", "telemetry-normalizer")
DATABASE_URL = os.getenv("DATABASE_URL", "postgresql://postgres:postgres@postgres:5432/production_intelligence")
OTLP_ENDPOINT = os.getenv("OTEL_EXPORTER_OTLP_ENDPOINT", "http://otel-collector:4317")

INGESTED = Counter("telemetry_normalizer_events_ingested_total", "Telemetry events ingested", ["event_type"])
OTLP_INGESTED = Counter("telemetry_normalizer_otlp_records_ingested_total", "OTLP records ingested", ["signal"])


class TelemetryEvent(BaseModel):
    event_type: Literal["log", "metric", "trace", "queue", "infra", "deployment"] = "log"
    service_name: str | None = None
    severity: str | None = "info"
    trace_id: str | None = None
    span_id: str | None = None
    transaction_id: str | None = None
    correlation_id: str | None = None
    metric_name: str | None = None
    metric_value: float | None = None
    attributes: dict[str, Any] = Field(default_factory=dict)
    observed_at: datetime = Field(default_factory=lambda: datetime.now(UTC))


class DeploymentEvent(BaseModel):
    service_name: str
    version: str
    environment: str = "local"
    status: Literal["started", "succeeded", "failed", "rolled_back"]
    deployed_at: datetime = Field(default_factory=lambda: datetime.now(UTC))
    metadata: dict[str, Any] = Field(default_factory=dict)


class InfraEvent(BaseModel):
    resource_type: str
    resource_name: str
    severity: Literal["info", "warning", "critical"]
    event_name: str
    status: str
    attributes: dict[str, Any] = Field(default_factory=dict)
    observed_at: datetime = Field(default_factory=lambda: datetime.now(UTC))


def setup_observability(app: FastAPI) -> None:
    if os.getenv("NORMALIZER_SELF_OBSERVABILITY", "false").lower() != "true":
        return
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
    if isinstance(value, datetime):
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


def insert_telemetry(conn, event: TelemetryEvent) -> int:
    row = conn.execute(
        """
        INSERT INTO telemetry_events
            (event_type, service_name, severity, trace_id, span_id, transaction_id, correlation_id,
             metric_name, metric_value, attributes, observed_at)
        VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
        RETURNING id
        """,
        (
            event.event_type,
            event.service_name,
            event.severity,
            event.trace_id,
            event.span_id,
            event.transaction_id,
            event.correlation_id,
            event.metric_name,
            event.metric_value,
            Jsonb(event.attributes),
            event.observed_at,
        ),
    ).fetchone()
    INGESTED.labels(event_type=event.event_type).inc()
    return row["id"]


def hex_id(value: bytes) -> str | None:
    return value.hex() if value else None


def unix_nano_to_datetime(value: int) -> datetime:
    if not value:
        return datetime.now(UTC)
    seconds, nanos = divmod(int(value), 1_000_000_000)
    return datetime.fromtimestamp(seconds + (nanos / 1_000_000_000), tz=UTC)


def kvlist_to_dict(items) -> dict[str, Any]:
    attributes: dict[str, Any] = {}
    for item in items:
        value = item.value
        if value.HasField("string_value"):
            attributes[item.key] = value.string_value
        elif value.HasField("bool_value"):
            attributes[item.key] = value.bool_value
        elif value.HasField("int_value"):
            attributes[item.key] = value.int_value
        elif value.HasField("double_value"):
            attributes[item.key] = value.double_value
        elif value.HasField("array_value"):
            attributes[item.key] = MessageToDict(value.array_value, preserving_proto_field_name=True)
        elif value.HasField("kvlist_value"):
            attributes[item.key] = MessageToDict(value.kvlist_value, preserving_proto_field_name=True)
        elif value.HasField("bytes_value"):
            attributes[item.key] = value.bytes_value.hex()
    return attributes


def resource_service_name(resource) -> str | None:
    attributes = kvlist_to_dict(resource.attributes)
    return attributes.get("service.name")


def severity_from_log(log_record) -> str:
    if log_record.severity_text:
        return log_record.severity_text.lower()
    if log_record.severity_number >= 17:
        return "error"
    if log_record.severity_number >= 13:
        return "warning"
    return "info"


def log_body(log_record) -> Any:
    value = log_record.body
    if value.HasField("string_value"):
        return value.string_value
    if value.HasField("bool_value"):
        return value.bool_value
    if value.HasField("int_value"):
        return value.int_value
    if value.HasField("double_value"):
        return value.double_value
    if value.HasField("kvlist_value"):
        return MessageToDict(value.kvlist_value, preserving_proto_field_name=True)
    if value.HasField("array_value"):
        return MessageToDict(value.array_value, preserving_proto_field_name=True)
    return None


def first_attribute(attributes: dict[str, Any], keys: list[str]) -> str | None:
    for key in keys:
        value = attributes.get(key)
        if value not in (None, ""):
            return str(value)
    return None


def extracted_correlation_id(attributes: dict[str, Any], resource_attributes: dict[str, Any]) -> str | None:
    keys = ["correlation_id", "correlation.id", "x-correlation-id", "transaction.correlation_id"]
    return first_attribute(attributes, keys) or first_attribute(resource_attributes, keys)


def extracted_transaction_id(attributes: dict[str, Any], resource_attributes: dict[str, Any]) -> str | None:
    keys = ["transaction_id", "transaction.id", "transactionId"]
    value = first_attribute(attributes, keys) or first_attribute(resource_attributes, keys)
    if value is None:
        return None
    try:
        return str(UUID(value))
    except ValueError:
        return None


app = FastAPI(title="Telemetry Normalizer", version="0.1.0")
setup_observability(app)


@app.get("/health")
def health() -> dict:
    return {"status": "ok", "service": SERVICE_NAME}


@app.get("/metrics")
def metrics_endpoint() -> Response:
    return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)


@app.post("/events", status_code=202)
def ingest_event(event: TelemetryEvent) -> dict:
    with connection() as conn:
        event_id = insert_telemetry(conn, event)
        conn.commit()
    return {"accepted": True, "event_id": event_id}


@app.get("/events/recent")
def recent_events(event_type: Literal["log", "metric", "trace", "queue", "infra", "deployment"] | None = None, limit: int = 50) -> dict:
    limit = max(1, min(limit, 500))
    with connection() as conn:
        if event_type:
            rows = conn.execute(
                """
                SELECT *
                FROM telemetry_events
                WHERE event_type = %s
                ORDER BY observed_at DESC, id DESC
                LIMIT %s
                """,
                (event_type, limit),
            ).fetchall()
        else:
            rows = conn.execute(
                """
                SELECT *
                FROM telemetry_events
                ORDER BY observed_at DESC, id DESC
                LIMIT %s
                """,
                (limit,),
            ).fetchall()
    return {"events": [jsonable(dict(row)) for row in rows]}


@app.post("/v1/traces", status_code=202)
async def ingest_otlp_traces(request: Request) -> dict:
    body = await request.body()
    export = ExportTraceServiceRequest()
    try:
        export.ParseFromString(body)
    except Exception as exc:
        raise HTTPException(status_code=400, detail=f"invalid OTLP trace payload: {exc}") from exc
    inserted = 0
    with connection() as conn:
        for resource_span in export.resource_spans:
            service_name = resource_service_name(resource_span.resource)
            resource_attributes = kvlist_to_dict(resource_span.resource.attributes)
            for scope_span in resource_span.scope_spans:
                scope = {
                    "name": scope_span.scope.name,
                    "version": scope_span.scope.version,
                }
                for span in scope_span.spans:
                    span_attributes = kvlist_to_dict(span.attributes)
                    attributes = {
                        "name": span.name,
                        "kind": span.kind,
                        "status_code": span.status.code,
                        "status_message": span.status.message,
                        "resource": resource_attributes,
                        "scope": scope,
                        "span_attributes": span_attributes,
                    }
                    insert_telemetry(
                        conn,
                        TelemetryEvent(
                            event_type="trace",
                            service_name=service_name,
                            severity="error" if span.status.code == 2 else "info",
                            trace_id=hex_id(span.trace_id),
                            span_id=hex_id(span.span_id),
                            transaction_id=extracted_transaction_id(span_attributes, resource_attributes),
                            correlation_id=extracted_correlation_id(span_attributes, resource_attributes),
                            attributes=attributes,
                            observed_at=unix_nano_to_datetime(span.start_time_unix_nano),
                        ),
                    )
                    inserted += 1
        conn.commit()
    OTLP_INGESTED.labels(signal="trace").inc(inserted)
    return {"accepted": True, "signal": "trace", "inserted": inserted}


@app.post("/v1/logs", status_code=202)
async def ingest_otlp_logs(request: Request) -> dict:
    body = await request.body()
    export = ExportLogsServiceRequest()
    try:
        export.ParseFromString(body)
    except Exception as exc:
        raise HTTPException(status_code=400, detail=f"invalid OTLP log payload: {exc}") from exc
    inserted = 0
    with connection() as conn:
        for resource_log in export.resource_logs:
            service_name = resource_service_name(resource_log.resource)
            resource_attributes = kvlist_to_dict(resource_log.resource.attributes)
            for scope_log in resource_log.scope_logs:
                scope = {
                    "name": scope_log.scope.name,
                    "version": scope_log.scope.version,
                }
                for log_record in scope_log.log_records:
                    log_attributes = kvlist_to_dict(log_record.attributes)
                    attributes = {
                        "body": log_body(log_record),
                        "resource": resource_attributes,
                        "scope": scope,
                        "log_attributes": log_attributes,
                    }
                    insert_telemetry(
                        conn,
                        TelemetryEvent(
                            event_type="log",
                            service_name=service_name,
                            severity=severity_from_log(log_record),
                            trace_id=hex_id(log_record.trace_id),
                            span_id=hex_id(log_record.span_id),
                            transaction_id=extracted_transaction_id(log_attributes, resource_attributes),
                            correlation_id=extracted_correlation_id(log_attributes, resource_attributes),
                            attributes=attributes,
                            observed_at=unix_nano_to_datetime(log_record.time_unix_nano),
                        ),
                    )
                    inserted += 1
        conn.commit()
    OTLP_INGESTED.labels(signal="log").inc(inserted)
    return {"accepted": True, "signal": "log", "inserted": inserted}


@app.post("/events/log", status_code=202)
def ingest_log(event: TelemetryEvent) -> dict:
    event.event_type = "log"
    return ingest_event(event)


@app.post("/events/metric", status_code=202)
def ingest_metric(event: TelemetryEvent) -> dict:
    event.event_type = "metric"
    return ingest_event(event)


@app.post("/events/deployment", status_code=202)
def ingest_deployment(event: DeploymentEvent) -> dict:
    with connection() as conn:
        row = conn.execute(
            """
            INSERT INTO deployments (service_name, version, environment, status, deployed_at, metadata)
            VALUES (%s, %s, %s, %s, %s, %s)
            RETURNING id
            """,
            (event.service_name, event.version, event.environment, event.status, event.deployed_at, Jsonb(event.metadata)),
        ).fetchone()
        insert_telemetry(
            conn,
            TelemetryEvent(
                event_type="deployment",
                service_name=event.service_name,
                severity="info" if event.status == "succeeded" else "warning",
                attributes=event.model_dump(mode="json"),
                observed_at=event.deployed_at,
            ),
        )
        conn.commit()
    return {"accepted": True, "deployment_id": row["id"]}


@app.post("/events/infra", status_code=202)
def ingest_infra(event: InfraEvent) -> dict:
    with connection() as conn:
        row = conn.execute(
            """
            INSERT INTO infra_events (resource_type, resource_name, severity, event_name, status, attributes, observed_at)
            VALUES (%s, %s, %s, %s, %s, %s, %s)
            RETURNING id
            """,
            (event.resource_type, event.resource_name, event.severity, event.event_name, event.status, Jsonb(event.attributes), event.observed_at),
        ).fetchone()
        insert_telemetry(
            conn,
            TelemetryEvent(
                event_type="infra",
                service_name=event.resource_name,
                severity=event.severity,
                attributes=event.model_dump(mode="json"),
                observed_at=event.observed_at,
            ),
        )
        conn.commit()
    return {"accepted": True, "infra_event_id": row["id"]}


@app.post("/events/simulations/reset", status_code=202)
def reset_simulation_events() -> dict:
    with connection() as conn:
        deployments = conn.execute(
            "DELETE FROM deployments WHERE metadata->>'simulation' = 'true'"
        ).rowcount
        infra_events = conn.execute(
            "DELETE FROM infra_events WHERE attributes->>'simulation' = 'true'"
        ).rowcount
        telemetry_events = conn.execute(
            """
            DELETE FROM telemetry_events
            WHERE attributes #>> '{metadata,simulation}' = 'true'
               OR attributes #>> '{attributes,simulation}' = 'true'
            """
        ).rowcount
        conn.commit()
    return {
        "accepted": True,
        "deleted": {
            "deployments": deployments,
            "infra_events": infra_events,
            "telemetry_events": telemetry_events,
        },
    }


@app.post("/failures/infrastructure", status_code=202)
def simulate_infrastructure_failure(request: Request, event: InfraEvent) -> dict:
    return ingest_infra(event)
