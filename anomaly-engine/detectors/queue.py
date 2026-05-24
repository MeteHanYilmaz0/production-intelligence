from __future__ import annotations

from typing import Any

from feature_pipeline.extractor import FeatureVector


class QueueBacklogDetector:
    def __init__(self, backlog_threshold: int = 25):
        self.backlog_threshold = backlog_threshold

    def detect(self, features: FeatureVector) -> list[dict[str, Any]]:
        findings: list[dict[str, Any]] = []
        if features.queue_depth >= self.backlog_threshold:
            findings.append({
                "anomaly_type": "queue_backlog_anomaly",
                "score": min(features.queue_depth / self.backlog_threshold, 5),
                "evidence": {
                    "queue_depth": features.queue_depth,
                    "consumers": features.queue_consumers,
                    "rule": "queue_depth_threshold",
                },
            })
        if features.queue_depth > 0 and features.queue_consumers == 0:
            findings.append({
                "anomaly_type": "queue_backlog_anomaly",
                "score": 5,
                "evidence": {
                    "queue_depth": features.queue_depth,
                    "consumers": features.queue_consumers,
                    "rule": "no_active_consumers",
                },
            })
        return findings
