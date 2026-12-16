from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any

from reconstruction.transaction_reconstructor import EXPECTED_FLOW, ReconstructedTransaction


@dataclass
class FeatureVector:
    transaction_id: str | None
    duration_ms: float | None
    provider_latency_ms: float | None
    missing_steps: list[str]
    failed_events: list[dict[str, Any]]
    queue_depth: int
    queue_consumers: int
    retry_count: int
    error_rate: float
    recent_deployments: list[dict[str, Any]]
    recent_infra_events: list[dict[str, Any]]
    telemetry_evidence: dict[str, Any]
    recent_transaction_count: int

    def as_dict(self) -> dict[str, Any]:
        return {
            "transaction_id": self.transaction_id,
            "duration_ms": self.duration_ms,
            "provider_latency_ms": self.provider_latency_ms,
            "missing_steps": self.missing_steps,
            "failed_events": self.failed_events,
            "queue_depth": self.queue_depth,
            "queue_consumers": self.queue_consumers,
            "retry_count": self.retry_count,
            "error_rate": self.error_rate,
            "recent_deployments": self.recent_deployments,
            "recent_infra_events": self.recent_infra_events,
            "telemetry_evidence": self.telemetry_evidence,
            "recent_transaction_count": self.recent_transaction_count,
        }


class FeatureExtractor:
    def extract(
        self,
        reconstructed: ReconstructedTransaction | None,
        queue_metrics: dict[str, Any],
        deployments: list[dict[str, Any]],
        infra_events: list[dict[str, Any]],
        recent_transaction_count: int,
    ) -> FeatureVector:
        if reconstructed is None:
            return FeatureVector(
                transaction_id=None,
                duration_ms=None,
                provider_latency_ms=None,
                missing_steps=[],
                failed_events=[],
                queue_depth=int(queue_metrics.get("messages_ready", 0) or 0),
                queue_consumers=int(queue_metrics.get("consumers", 0) or 0),
                retry_count=int(queue_metrics.get("retry_count", 0) or 0),
                error_rate=float(queue_metrics.get("error_rate", 0) or 0),
                recent_deployments=deployments,
                recent_infra_events=infra_events,
                telemetry_evidence={
                    "trace_count": 0,
                    "log_count": 0,
                    "error_log_count": 0,
                    "services": [],
                    "trace_ids": [],
                    "recent_errors": [],
                },
                recent_transaction_count=recent_transaction_count,
            )

        event_types = reconstructed.event_types
        provider_events = [event for event in reconstructed.events if event["event_type"] == "external_provider.call"]
        provider_event = provider_events[-1] if provider_events else None
        failed_events = [event for event in reconstructed.events if event.get("status") not in ("OK", "COMPLETED", "PENDING")]
        # Provider calls give a lower bound when worker metadata is missing.
        retry_count = max(len(provider_events) - 1, 0)
        for event in reconstructed.events:
            # Consumption and provider events repeat the same zero-based attempt.
            payload = event.get("payload") or {}
            retries = int(payload.get("retry_count", 0) or 0)
            if event["event_type"] == "queue.retry_exhausted":
                # The worker increments the counter before reporting exhaustion.
                retries -= 1
            retry_count = max(retry_count, retries)
        error_rate = len(failed_events) / len(reconstructed.events) if reconstructed.events else 0
        telemetry_events = reconstructed.telemetry_events
        trace_events = [event for event in telemetry_events if event.get("event_type") == "trace"]
        log_events = [event for event in telemetry_events if event.get("event_type") == "log"]
        error_logs = [
            event for event in log_events
            if str(event.get("severity") or "").lower() in {"error", "fatal", "critical"}
        ]
        telemetry_evidence = {
            "trace_count": len(trace_events),
            "log_count": len(log_events),
            "error_log_count": len(error_logs),
            "services": sorted({
                event["service_name"]
                for event in telemetry_events
                if event.get("service_name")
            }),
            "trace_ids": reconstructed.trace_ids(),
            "recent_errors": [
                {
                    "service_name": event.get("service_name"),
                    "severity": event.get("severity"),
                    "trace_id": event.get("trace_id"),
                    "span_id": event.get("span_id"),
                    "body": (event.get("attributes") or {}).get("body"),
                }
                for event in error_logs[-5:]
            ],
        }
        return FeatureVector(
            transaction_id=reconstructed.transaction_id,
            duration_ms=reconstructed.duration_ms(),
            provider_latency_ms=provider_event.get("latency_ms") if provider_event else None,
            missing_steps=[step for step in EXPECTED_FLOW if step not in event_types],
            failed_events=failed_events,
            queue_depth=int(queue_metrics.get("messages_ready", 0) or 0) + int(queue_metrics.get("messages_unacknowledged", 0) or 0),
            queue_consumers=int(queue_metrics.get("consumers", 0) or 0),
            retry_count=retry_count,
            error_rate=error_rate,
            recent_deployments=deployments,
            recent_infra_events=infra_events,
            telemetry_evidence=telemetry_evidence,
            recent_transaction_count=recent_transaction_count,
        )


def within_minutes(ts: datetime, minutes: int) -> bool:
    if ts.tzinfo is None:
        ts = ts.replace(tzinfo=timezone.utc)
    age_seconds = (datetime.now(timezone.utc) - ts).total_seconds()
    return age_seconds <= minutes * 60
