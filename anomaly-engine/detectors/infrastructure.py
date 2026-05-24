from __future__ import annotations

from feature_pipeline.extractor import FeatureVector


class InfrastructureAnomalyDetector:
    def detect(self, features: FeatureVector) -> list[dict]:
        critical = [event for event in features.recent_infra_events if event.get("severity") == "critical"]
        warnings = [event for event in features.recent_infra_events if event.get("severity") == "warning"]
        if critical:
            return [{
                "anomaly_type": "infrastructure_anomaly",
                "score": 5,
                "evidence": {"critical_infra_events": critical},
            }]
        if len(warnings) >= 3:
            return [{
                "anomaly_type": "infrastructure_anomaly",
                "score": 3,
                "evidence": {"warning_infra_events": warnings},
            }]
        return []
