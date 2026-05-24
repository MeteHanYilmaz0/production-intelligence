from __future__ import annotations

from typing import Any

from feature_pipeline.extractor import FeatureVector


class AnomalyScorer:
    DEFAULT_WEIGHTS = {
        "latency": 0.4,
        "queue": 0.3,
        "error": 0.2,
        "retry": 0.1,
    }

    def __init__(self, weights: dict[str, float] | None = None, queue_depth_reference: int = 25, retry_reference: int = 3) -> None:
        self.weights = weights or self.DEFAULT_WEIGHTS
        self.queue_depth_reference = queue_depth_reference
        self.retry_reference = retry_reference

    def severity(self, score: float) -> str:
        if score >= 0.66:
            return "high"
        if score >= 0.33:
            return "medium"
        return "low"

    def normalize(self, findings: list[dict], features: FeatureVector | None = None) -> list[dict]:
        normalized = []
        for finding in findings:
            signal_scores = self.signal_scores(finding, features)
            score = self.weighted_score(signal_scores)
            normalized.append({
                **finding,
                "score": score,
                "severity": self.severity(score),
                "signal_scores": signal_scores,
                "score_weights": self.weights,
            })
        return normalized

    def signal_scores(self, finding: dict[str, Any], features: FeatureVector | None) -> dict[str, float]:
        return {
            "latency": self._latency_signal(finding),
            "queue": self._queue_signal(finding, features),
            "error": self._error_signal(finding, features),
            "retry": self._retry_signal(finding, features),
        }

    def weighted_score(self, signal_scores: dict[str, float]) -> float:
        score = sum(self.weights[name] * signal_scores.get(name, 0) for name in self.weights)
        return round(self._clamp(score), 4)

    def _latency_signal(self, finding: dict[str, Any]) -> float:
        if finding.get("anomaly_type") != "latency_anomaly":
            return 0.0
        evidence = finding.get("evidence", {}) or {}
        value_ms = evidence.get("value_ms")
        upper_bound_ms = evidence.get("upper_bound_ms")
        if value_ms is not None and upper_bound_ms:
            return self._clamp((float(value_ms) - float(upper_bound_ms)) / float(upper_bound_ms))

        raw_score = float(finding.get("score", 0) or 0)
        if raw_score > 1:
            return self._clamp(raw_score / 5)
        return self._clamp(raw_score)

    def _queue_signal(self, finding: dict[str, Any], features: FeatureVector | None) -> float:
        evidence = finding.get("evidence", {}) or {}
        queue_depth = evidence.get("queue_depth")
        consumers = evidence.get("consumers")
        if features is not None:
            queue_depth = features.queue_depth if queue_depth is None else queue_depth
            consumers = features.queue_consumers if consumers is None else consumers
        queue_depth = int(queue_depth or 0)
        consumers = int(consumers if consumers is not None else 1)
        if queue_depth > 0 and consumers == 0:
            return 1.0
        return self._clamp(queue_depth / self.queue_depth_reference)

    def _error_signal(self, finding: dict[str, Any], features: FeatureVector | None) -> float:
        evidence = finding.get("evidence", {}) or {}
        if evidence.get("error_rate") is not None:
            return self._clamp(float(evidence["error_rate"]))
        if features is not None:
            return self._clamp(features.error_rate)
        failed_events = evidence.get("failed_events") or []
        return self._clamp(len(failed_events) / 5)

    def _retry_signal(self, finding: dict[str, Any], features: FeatureVector | None) -> float:
        evidence = finding.get("evidence", {}) or {}
        retry_count = evidence.get("retry_count")
        if features is not None and retry_count is None:
            retry_count = features.retry_count
        return self._clamp(float(retry_count or 0) / self.retry_reference)

    def _clamp(self, value: float) -> float:
        return max(0.0, min(float(value), 1.0))
