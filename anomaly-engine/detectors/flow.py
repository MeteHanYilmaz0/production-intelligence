from __future__ import annotations

from typing import Any

from feature_pipeline.extractor import FeatureVector
from reconstruction.transaction_reconstructor import EXPECTED_FLOW, ReconstructedTransaction


class DependencyFlowDetector:
    def detect(self, reconstructed: ReconstructedTransaction | None, features: FeatureVector) -> list[dict[str, Any]]:
        if reconstructed is None:
            return []
        findings: list[dict[str, Any]] = []
        event_types = reconstructed.event_types

        if features.missing_steps:
            findings.append({
                "anomaly_type": "dependency_flow_anomaly",
                "score": min(1 + len(features.missing_steps), 5),
                "evidence": {"missing_steps": features.missing_steps, "expected_flow": EXPECTED_FLOW, "actual_flow": event_types},
            })

        expected_positions = [event_types.index(step) for step in EXPECTED_FLOW if step in event_types]
        if expected_positions != sorted(expected_positions):
            findings.append({
                "anomaly_type": "dependency_flow_anomaly",
                "score": 4,
                "evidence": {"rule": "out_of_order_flow", "expected_flow": EXPECTED_FLOW, "actual_flow": event_types},
            })

        if features.failed_events:
            findings.append({
                "anomaly_type": "dependency_flow_anomaly",
                "score": 3,
                "evidence": {"failed_events": features.failed_events},
            })
        return findings
