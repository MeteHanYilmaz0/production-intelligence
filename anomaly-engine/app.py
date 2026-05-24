from __future__ import annotations

import os
from datetime import date, datetime
from decimal import Decimal
from typing import Any
from uuid import UUID

import psycopg
import requests
from fastapi import FastAPI, HTTPException, Query
from fastapi.responses import Response
from prometheus_client import CONTENT_TYPE_LATEST, Counter, generate_latest
from psycopg.rows import dict_row
from psycopg.types.json import Jsonb
from pydantic import BaseModel

from detectors.deployment import DeploymentRegressionDetector
from detectors.flow import DependencyFlowDetector
from detectors.infrastructure import InfrastructureAnomalyDetector
from detectors.latency import LatencyAnomalyDetector
from detectors.queue import QueueBacklogDetector
from feature_pipeline.extractor import FeatureExtractor
from reconstruction.transaction_reconstructor import TransactionReconstructor
from root_cause.inferer import RootCauseInferer
from scoring.scorer import AnomalyScorer

try:
    from opentelemetry import trace
    from opentelemetry.exporter.otlp.proto.grpc.trace_exporter import OTLPSpanExporter
    from opentelemetry.instrumentation.fastapi import FastAPIInstrumentor
    from opentelemetry.sdk.resources import Resource
    from opentelemetry.sdk.trace import TracerProvider
    from opentelemetry.sdk.trace.export import BatchSpanProcessor
except Exception:  # pragma: no cover
    trace = None


SERVICE_NAME = os.getenv("SERVICE_NAME", "anomaly-engine")
DATABASE_URL = os.getenv("DATABASE_URL", "postgresql://postgres:postgres@postgres:5432/production_intelligence")
OTLP_ENDPOINT = os.getenv("OTEL_EXPORTER_OTLP_ENDPOINT", "http://otel-collector:4317")
RABBITMQ_MANAGEMENT_URL = os.getenv("RABBITMQ_MANAGEMENT_URL", "http://rabbitmq:15672")
RABBITMQ_MANAGEMENT_USER = os.getenv("RABBITMQ_MANAGEMENT_USER", "guest")
RABBITMQ_MANAGEMENT_PASSWORD = os.getenv("RABBITMQ_MANAGEMENT_PASSWORD", "guest")
TRANSACTION_QUEUE = os.getenv("TRANSACTION_QUEUE", "integration.transaction.created")
INCIDENT_GROUP_WINDOW_MINUTES = int(os.getenv("INCIDENT_GROUP_WINDOW_MINUTES", "30"))
INCIDENT_LOW_CONFIDENCE_THRESHOLD = float(os.getenv("INCIDENT_LOW_CONFIDENCE_THRESHOLD", "0.6"))

EVALUATIONS = Counter("anomaly_engine_evaluations_total", "Anomaly evaluations")
ANOMALIES_CREATED = Counter("anomaly_engine_anomalies_created_total", "Anomalies created", ["type", "severity"])
ROOT_CAUSES_CREATED = Counter("anomaly_engine_root_causes_created_total", "Root cause classifications created", ["category"])
INCIDENTS_GROUPED = Counter(
    "anomaly_engine_incidents_grouped_total",
    "Incident grouping operations",
    ["root_cause", "anomaly_type", "confidence_bucket", "operation"],
)


class EvaluationRequest(BaseModel):
    transaction_id: str | None = None
    window_minutes: int = 15


class IncidentStatusUpdate(BaseModel):
    status: str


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


def queue_metrics() -> dict[str, Any]:
    try:
        response = requests.get(
            f"{RABBITMQ_MANAGEMENT_URL}/api/queues/%2F/{TRANSACTION_QUEUE}",
            auth=(RABBITMQ_MANAGEMENT_USER, RABBITMQ_MANAGEMENT_PASSWORD),
            timeout=3,
        )
        if response.status_code == 404:
            return {"messages_ready": 0, "messages_unacknowledged": 0, "consumers": 0}
        response.raise_for_status()
        body = response.json()
        return {
            "messages_ready": body.get("messages_ready", 0),
            "messages_unacknowledged": body.get("messages_unacknowledged", 0),
            "consumers": body.get("consumers", 0),
        }
    except Exception as exc:
        return {"messages_ready": 0, "messages_unacknowledged": 0, "consumers": 0, "error": str(exc)}


def load_context(conn, transaction_id: str | None, window_minutes: int) -> tuple[dict | None, list[dict], list[dict], list[dict], list[dict], dict[str, dict[str, Any]], int]:
    transaction = None
    events: list[dict] = []
    telemetry_events: list[dict] = []
    if transaction_id:
        transaction = conn.execute("SELECT * FROM transactions WHERE id = %s", (transaction_id,)).fetchone()
        events = conn.execute(
            "SELECT * FROM transaction_events WHERE transaction_id = %s ORDER BY created_at ASC, id ASC",
            (transaction_id,),
        ).fetchall()
        trace_ids = [
            row["trace_id"]
            for row in conn.execute(
                """
                SELECT DISTINCT trace_id
                FROM transaction_events
                WHERE transaction_id = %s
                  AND trace_id IS NOT NULL
                """,
                (transaction_id,),
            ).fetchall()
            if row.get("trace_id")
        ]
        correlation_id = transaction.get("correlation_id") if transaction else None
        telemetry_events = conn.execute(
            """
            SELECT *
            FROM telemetry_events
            WHERE transaction_id = %s
               OR (%s::text IS NOT NULL AND correlation_id = %s::text)
               OR (cardinality(%s::text[]) > 0 AND trace_id = ANY(%s::text[]))
            ORDER BY observed_at ASC, id ASC
            LIMIT 500
            """,
            (transaction_id, correlation_id, correlation_id, trace_ids, trace_ids),
        ).fetchall()

    deployments = conn.execute(
        "SELECT * FROM deployments WHERE deployed_at >= NOW() - (%s || ' minutes')::interval ORDER BY deployed_at DESC",
        (window_minutes,),
    ).fetchall()
    infra_events = conn.execute(
        "SELECT * FROM infra_events WHERE observed_at >= NOW() - (%s || ' minutes')::interval ORDER BY observed_at DESC",
        (window_minutes,),
    ).fetchall()
    provider_latency_history = [
        float(row["latency_ms"])
        for row in conn.execute(
            """
            SELECT latency_ms FROM transaction_events
            WHERE event_type = 'external_provider.call'
              AND dependency = 'external-provider-mock'
              AND latency_ms IS NOT NULL
              AND (%s::uuid IS NULL OR transaction_id <> %s::uuid)
              AND transaction_id NOT IN (
                  SELECT transaction_id FROM anomalies
                  WHERE transaction_id IS NOT NULL
                    AND anomaly_type = 'latency_anomaly'
              )
            ORDER BY created_at DESC
            LIMIT 100
            """,
            (transaction_id, transaction_id),
        ).fetchall()
    ]
    transaction_duration_history = [
        float(row["duration_ms"])
        for row in conn.execute(
            """
            WITH event_bounds AS (
                SELECT
                    transaction_id,
                    MIN(created_at) AS started_at,
                    MAX(created_at) AS finished_at
                FROM transaction_events
                WHERE (%s::uuid IS NULL OR transaction_id <> %s::uuid)
                  AND transaction_id NOT IN (
                      SELECT transaction_id FROM anomalies
                      WHERE transaction_id IS NOT NULL
                        AND anomaly_type = 'latency_anomaly'
                  )
                GROUP BY transaction_id
                HAVING COUNT(*) >= 5
            )
            SELECT EXTRACT(EPOCH FROM (finished_at - started_at)) * 1000 AS duration_ms
            FROM event_bounds
            ORDER BY finished_at DESC
            LIMIT 100
            """,
            (transaction_id, transaction_id),
        ).fetchall()
    ]
    latency_baselines = {
        "provider_latency": {
            "service_name": "external-provider-mock",
            "values": provider_latency_history,
        },
        "transaction_duration": {
            "service_name": "transaction-service",
            "values": transaction_duration_history,
        },
    }
    recent_count = conn.execute(
        "SELECT COUNT(*) AS count FROM transactions WHERE created_at >= NOW() - (%s || ' minutes')::interval",
        (window_minutes,),
    ).fetchone()["count"]
    return transaction, list(events), list(telemetry_events), list(deployments), list(infra_events), latency_baselines, recent_count


def baseline_status(latency_baselines: dict[str, dict[str, Any]]) -> dict[str, dict[str, Any]]:
    status = {}
    for name, baseline in latency_baselines.items():
        values = baseline.get("values", [])
        sample_count = len(values)
        ready = sample_count >= latency_detector.min_samples
        status[name] = {
            "service_name": baseline.get("service_name"),
            "sample_count": sample_count,
            "min_samples": latency_detector.min_samples,
            "ready": ready,
            "reason": None if ready else "insufficient_history",
        }
    return status


def persist_anomaly(conn, transaction_id: str | None, finding: dict, root_cause_category: str) -> dict:
    row = conn.execute(
        """
        INSERT INTO anomalies (transaction_id, anomaly_type, score, severity, root_cause_category, evidence)
        VALUES (%s, %s, %s, %s, %s, %s)
        RETURNING *
        """,
        (
            transaction_id,
            finding["anomaly_type"],
            finding["score"],
            finding["severity"],
            root_cause_category,
            Jsonb(jsonable(finding.get("evidence", {}))),
        ),
    ).fetchone()
    ANOMALIES_CREATED.labels(type=finding["anomaly_type"], severity=finding["severity"]).inc()
    ROOT_CAUSES_CREATED.labels(category=root_cause_category).inc()
    return jsonable(dict(row))


def ensure_incident_schema(conn) -> None:
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS incidents (
            id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
            anomaly_ids UUID[] NOT NULL DEFAULT '{}',
            title TEXT NOT NULL,
            summary TEXT,
            status TEXT NOT NULL DEFAULT 'open',
            created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
            updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
        )
        """
    )
    conn.execute("CREATE INDEX IF NOT EXISTS idx_incidents_status_updated ON incidents(status, updated_at DESC)")
    conn.execute("CREATE INDEX IF NOT EXISTS idx_incidents_title_updated ON incidents(title, updated_at DESC)")


def evidence_fingerprint(finding: dict) -> str:
    evidence = finding.get("evidence", {}) or {}
    if evidence.get("service_name"):
        return f"service={evidence['service_name']}"
    if evidence.get("metric_name"):
        return f"metric={evidence['metric_name']}"
    if evidence.get("rule"):
        return f"rule={evidence['rule']}"
    if evidence.get("critical_infra_events"):
        first = evidence["critical_infra_events"][0]
        return f"infra={first.get('resource_name', first.get('event_name', 'unknown'))}"
    if evidence.get("recent_deployments"):
        first = evidence["recent_deployments"][0]
        return f"deployment={first.get('service_name', 'unknown')}"
    return "evidence=generic"


def confidence_bucket(finding: dict) -> str:
    confidence = float(finding.get("root_cause_confidence", 0) or 0)
    if confidence < INCIDENT_LOW_CONFIDENCE_THRESHOLD:
        return "low_confidence"
    if confidence >= 0.8:
        return "high_confidence"
    return "medium_confidence"


def incident_title(finding: dict) -> str:
    root_cause = finding.get("root_cause_category", "unknown_root_cause")
    anomaly_type = finding.get("anomaly_type", "unknown_anomaly")
    return f"{root_cause}:{anomaly_type}:{evidence_fingerprint(finding)}:{confidence_bucket(finding)}"


def incident_summary(finding: dict, anomaly_count: int = 1) -> str:
    severity = finding.get("severity", "unknown")
    score = finding.get("score", 0)
    root_cause = finding.get("root_cause_category", "unknown_root_cause")
    anomaly_type = finding.get("anomaly_type", "unknown_anomaly")
    confidence = finding.get("root_cause_confidence", 0)
    fingerprint = evidence_fingerprint(finding)
    return (
        f"{severity} {anomaly_type} detected with score {score}. "
        f"Likely root cause: {root_cause} with confidence {confidence}. "
        f"Grouped anomalies: {anomaly_count}. Primary evidence: {fingerprint}."
    )


def upsert_incidents(conn, anomalies: list[dict], findings: list[dict]) -> list[dict]:
    ensure_incident_schema(conn)
    incidents: list[dict] = []
    for anomaly, finding in zip(anomalies, findings):
        title = incident_title(finding)
        existing = conn.execute(
            """
            SELECT *
            FROM incidents
            WHERE title = %s
              AND status IN ('open', 'acknowledged')
              AND updated_at >= NOW() - (%s || ' minutes')::interval
            ORDER BY updated_at DESC
            LIMIT 1
            """,
            (title, INCIDENT_GROUP_WINDOW_MINUTES),
        ).fetchone()
        anomaly_id = anomaly["id"]
        if existing:
            anomaly_ids = [str(item) for item in (existing.get("anomaly_ids") or [])]
            if anomaly_id not in anomaly_ids:
                anomaly_ids.append(anomaly_id)
            summary = incident_summary(finding, anomaly_count=len(anomaly_ids))
            row = conn.execute(
                """
                UPDATE incidents
                SET anomaly_ids = %s::uuid[], summary = %s, updated_at = NOW()
                WHERE id = %s
                RETURNING *
                """,
                (anomaly_ids, summary, existing["id"]),
            ).fetchone()
            operation = "updated"
        else:
            row = conn.execute(
                """
                INSERT INTO incidents (anomaly_ids, title, summary, status)
                VALUES (%s::uuid[], %s, %s, 'open')
                RETURNING *
                """,
                ([anomaly_id], title, incident_summary(finding)),
            ).fetchone()
            operation = "created"
        INCIDENTS_GROUPED.labels(
            root_cause=finding.get("root_cause_category", "unknown_root_cause"),
            anomaly_type=finding.get("anomaly_type", "unknown_anomaly"),
            confidence_bucket=confidence_bucket(finding),
            operation=operation,
        ).inc()
        incidents.append(jsonable(dict(row)))
    return incidents


reconstructor = TransactionReconstructor()
extractor = FeatureExtractor()
latency_detector = LatencyAnomalyDetector()
flow_detector = DependencyFlowDetector()
queue_detector = QueueBacklogDetector()
deployment_detector = DeploymentRegressionDetector()
infra_detector = InfrastructureAnomalyDetector()
scorer = AnomalyScorer()
inferer = RootCauseInferer()

app = FastAPI(title="Anomaly Engine", version="0.1.0")
setup_observability(app)


@app.get("/health")
def health() -> dict:
    return {"status": "ok", "service": SERVICE_NAME}


@app.get("/metrics")
def metrics_endpoint() -> Response:
    return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)


@app.post("/anomalies/evaluate")
def evaluate(request: EvaluationRequest) -> dict:
    EVALUATIONS.inc()
    with connection() as conn:
        transaction, events, telemetry_events, deployments, infra_events, latency_baselines, recent_count = load_context(
            conn,
            request.transaction_id,
            request.window_minutes,
        )
        reconstructed = (
            reconstructor.reconstruct(
                dict(transaction),
                [dict(event) for event in events],
                [dict(event) for event in telemetry_events],
            )
            if transaction
            else None
        )
        features = extractor.extract(
            reconstructed,
            queue_metrics(),
            [jsonable(dict(item)) for item in deployments],
            [jsonable(dict(item)) for item in infra_events],
            recent_count,
        )
        findings = []
        findings.extend(latency_detector.detect(features, latency_baselines))
        findings.extend(flow_detector.detect(reconstructed, features))
        findings.extend(queue_detector.detect(features))
        findings.extend(infra_detector.detect(features))
        findings.extend(deployment_detector.detect(features, findings))
        normalized = scorer.normalize(findings, features)
        classified = []
        for finding in normalized:
            root_cause = inferer.infer_details(finding, features)
            evidence = {
                **finding.get("evidence", {}),
                "root_cause_confidence": root_cause["confidence"],
                "evidence_rank": root_cause["evidence_rank"],
            }
            classified.append({
                **finding,
                "root_cause_category": root_cause["category"],
                "root_cause_confidence": root_cause["confidence"],
                "evidence": evidence,
            })
        persisted = [
            persist_anomaly(conn, features.transaction_id, finding, finding["root_cause_category"])
            for finding in classified
        ]
        incidents = upsert_incidents(conn, persisted, classified) if persisted else []
        conn.commit()

    return {
        "features": features.as_dict(),
        "latency_baselines": latency_baselines,
        "baseline_status": baseline_status(latency_baselines),
        "findings": classified,
        "persisted_anomalies": persisted,
        "incidents": incidents,
    }


@app.get("/anomalies/recent")
def recent_anomalies(limit: int = Query(default=50, ge=1, le=500)) -> dict:
    with connection() as conn:
        rows = conn.execute("SELECT * FROM anomalies ORDER BY created_at DESC LIMIT %s", (limit,)).fetchall()
    return {"anomalies": [jsonable(dict(row)) for row in rows]}


@app.get("/incidents/recent")
def recent_incidents(limit: int = Query(default=50, ge=1, le=500)) -> dict:
    with connection() as conn:
        ensure_incident_schema(conn)
        rows = conn.execute(
            """
            SELECT *
            FROM incidents
            ORDER BY updated_at DESC
            LIMIT %s
            """,
            (limit,),
        ).fetchall()
        conn.commit()
    return {"incidents": [jsonable(dict(row)) for row in rows]}


@app.patch("/incidents/{incident_id}/status")
def update_incident_status(incident_id: str, payload: IncidentStatusUpdate) -> dict:
    if payload.status not in {"open", "acknowledged", "resolved"}:
        raise HTTPException(status_code=422, detail="status must be open, acknowledged, or resolved")
    with connection() as conn:
        ensure_incident_schema(conn)
        row = conn.execute(
            """
            UPDATE incidents
            SET status = %s, updated_at = NOW()
            WHERE id = %s
            RETURNING *
            """,
            (payload.status, incident_id),
        ).fetchone()
        conn.commit()
    if row is None:
        raise HTTPException(status_code=404, detail="incident not found")
    return {"incident": jsonable(dict(row))}


@app.post("/baselines/train")
def train_baseline(window_hours: int = Query(default=24, ge=1, le=168)) -> dict:
    with connection() as conn:
        provider_rows = conn.execute(
            """
            SELECT latency_ms FROM transaction_events
            WHERE event_type = 'external_provider.call'
              AND latency_ms IS NOT NULL
              AND created_at >= NOW() - (%s || ' hours')::interval
            """,
            (window_hours,),
        ).fetchall()
        duration_rows = conn.execute(
            """
            WITH event_bounds AS (
                SELECT transaction_id, MIN(created_at) AS started_at, MAX(created_at) AS finished_at
                FROM transaction_events
                WHERE created_at >= NOW() - (%s || ' hours')::interval
                GROUP BY transaction_id
                HAVING COUNT(*) >= 5
            )
            SELECT EXTRACT(EPOCH FROM (finished_at - started_at)) * 1000 AS duration_ms
            FROM event_bounds
            """,
            (window_hours,),
        ).fetchall()
        provider_values = [float(row["latency_ms"]) for row in provider_rows]
        duration_values = [float(row["duration_ms"]) for row in duration_rows]
        model_state = {
            "provider_latency": {
                "service_name": "external-provider-mock",
                "sample_count": len(provider_values),
                "mean_ms": sum(provider_values) / len(provider_values) if provider_values else None,
                "max_ms": max(provider_values) if provider_values else None,
            },
            "transaction_duration": {
                "service_name": "transaction-service",
                "sample_count": len(duration_values),
                "mean_ms": sum(duration_values) / len(duration_values) if duration_values else None,
                "max_ms": max(duration_values) if duration_values else None,
            },
        }
        row = conn.execute(
            """
            INSERT INTO baseline_models (model_name, feature_set, model_state, trained_from, trained_to)
            VALUES ('rolling_latency_baseline', 'provider_latency_ms,transaction_duration_ms', %s,
                    NOW() - (%s || ' hours')::interval, NOW())
            RETURNING *
            """,
            (Jsonb(model_state), window_hours),
        ).fetchone()
        conn.commit()
    return {"baseline": jsonable(dict(row))}
