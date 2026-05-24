from __future__ import annotations

from feature_pipeline.extractor import FeatureVector


ROOT_CAUSE_CATEGORIES = [
    "external_dependency_issue",
    "queue_consumer_failure",
    "deployment_regression",
    "internal_service_degradation",
    "traffic_spike",
    "infrastructure_failure",
]


class RootCauseInferer:
    def infer_details(self, finding: dict, features: FeatureVector) -> dict:
        category = self.infer(finding, features)
        evidence_rank = self.evidence_rank(finding, features)
        confidence = min(0.95, 0.45 + (0.15 * len(evidence_rank)))
        return {
            "category": category,
            "confidence": round(confidence, 2),
            "evidence_rank": evidence_rank,
        }

    def infer(self, finding: dict, features: FeatureVector) -> str:
        anomaly_type = finding["anomaly_type"]
        evidence = finding.get("evidence", {})

        if anomaly_type == "deployment_regression":
            return "deployment_regression"
        if anomaly_type == "infrastructure_anomaly":
            return "infrastructure_failure"
        if anomaly_type == "queue_backlog_anomaly" or evidence.get("rule") == "no_active_consumers":
            return "queue_consumer_failure"
        if features.recent_deployments and anomaly_type in ("latency_anomaly", "dependency_flow_anomaly"):
            return "deployment_regression"
        if features.recent_infra_events:
            return "infrastructure_failure"
        if (
            "provider_latency_ms" in evidence
            or evidence.get("metric_name") == "provider_latency_ms"
            or evidence.get("service_name") == "external-provider-mock"
            or evidence.get("failed_events")
        ):
            return "external_dependency_issue"
        if features.recent_transaction_count >= 100:
            return "traffic_spike"
        return "internal_service_degradation"

    def evidence_rank(self, finding: dict, features: FeatureVector) -> list[str]:
        evidence = finding.get("evidence", {})
        ranked: list[str] = []
        if evidence.get("service_name"):
            ranked.append(f"service:{evidence['service_name']}")
        if evidence.get("metric_name"):
            ranked.append(f"metric:{evidence['metric_name']}")
        if features.queue_depth > 0:
            ranked.append(f"queue_depth:{features.queue_depth}")
        if features.error_rate > 0:
            ranked.append(f"error_rate:{features.error_rate}")
        if features.retry_count > 0:
            ranked.append(f"retry_count:{features.retry_count}")
        if features.recent_deployments:
            ranked.append("recent_deployment")
        if features.recent_infra_events:
            ranked.append("recent_infra_event")
        if not ranked:
            ranked.append("anomaly_evidence")
        return ranked[:5]
