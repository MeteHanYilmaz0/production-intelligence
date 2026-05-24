from __future__ import annotations

from typing import Any

from feature_pipeline.extractor import FeatureVector


class DeploymentRegressionDetector:
    def detect(self, features: FeatureVector, existing_findings: list[dict[str, Any]]) -> list[dict[str, Any]]:
        if not features.recent_deployments:
            return []
        has_behavioral_signal = any(
            finding["anomaly_type"] in ("latency_anomaly", "dependency_flow_anomaly") for finding in existing_findings
        )
        if not has_behavioral_signal:
            return []
        return [{
            "anomaly_type": "deployment_regression",
            "score": 4,
            "evidence": {
                "recent_deployments": features.recent_deployments,
                "linked_findings": [
                    {
                        "anomaly_type": finding.get("anomaly_type"),
                        "score": finding.get("score"),
                        "evidence": finding.get("evidence", {}),
                    }
                    for finding in existing_findings
                ],
            },
        }]
