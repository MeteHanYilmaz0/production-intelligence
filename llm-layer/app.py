from __future__ import annotations

import os
from typing import Any

from fastapi import FastAPI
from fastapi.responses import Response
from prometheus_client import CONTENT_TYPE_LATEST, Counter, generate_latest
from pydantic import BaseModel, Field

from explanation.explainer import IncidentExplainer
from summarization.summarizer import IncidentSummarizer

try:
    from opentelemetry import trace
    from opentelemetry.exporter.otlp.proto.grpc.trace_exporter import OTLPSpanExporter
    from opentelemetry.instrumentation.fastapi import FastAPIInstrumentor
    from opentelemetry.sdk.resources import Resource
    from opentelemetry.sdk.trace import TracerProvider
    from opentelemetry.sdk.trace.export import BatchSpanProcessor
except Exception:  # pragma: no cover
    trace = None


SERVICE_NAME = os.getenv("SERVICE_NAME", "llm-layer")
OTLP_ENDPOINT = os.getenv("OTEL_EXPORTER_OTLP_ENDPOINT", "http://otel-collector:4317")

EXPLANATIONS = Counter("llm_layer_explanations_total", "Incident explanations generated")
SUMMARIES = Counter("llm_layer_summaries_total", "Incident summaries generated")


class ExplainRequest(BaseModel):
    anomaly: dict[str, Any]
    transaction_flow: dict[str, Any] | None = None
    context: dict[str, Any] | None = None


class SummarizeRequest(BaseModel):
    anomalies: list[dict[str, Any]] = Field(default_factory=list)
    explanations: list[str] = Field(default_factory=list)


def setup_observability(app: FastAPI) -> None:
    if trace is None:
        return
    resource = Resource.create({"service.name": SERVICE_NAME})
    provider = TracerProvider(resource=resource)
    provider.add_span_processor(BatchSpanProcessor(OTLPSpanExporter(endpoint=OTLP_ENDPOINT, insecure=True)))
    trace.set_tracer_provider(provider)
    FastAPIInstrumentor.instrument_app(app)


explainer = IncidentExplainer()
summarizer = IncidentSummarizer()

app = FastAPI(title="LLM Explanation Layer", version="0.1.0")
setup_observability(app)


@app.get("/health")
def health() -> dict:
    return {"status": "ok", "service": SERVICE_NAME, "llm_enabled": bool(os.getenv("LLM_API_KEY") or os.getenv("OPENAI_API_KEY"))}


@app.get("/metrics")
def metrics_endpoint() -> Response:
    return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)


@app.post("/explain")
def explain(request: ExplainRequest) -> dict:
    EXPLANATIONS.inc()
    explanation = explainer.explain(request.anomaly, request.transaction_flow, request.context)
    return {"explanation": explanation}


@app.post("/summarize")
def summarize(request: SummarizeRequest) -> dict:
    SUMMARIES.inc()
    return summarizer.summarize(request.anomalies, request.explanations)
