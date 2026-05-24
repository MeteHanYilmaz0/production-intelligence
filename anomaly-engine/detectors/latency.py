from __future__ import annotations

from dataclasses import dataclass
from statistics import mean, pstdev
from typing import Any

from feature_pipeline.extractor import FeatureVector


@dataclass(frozen=True)
class RollingBaseline:
    metric_name: str
    service_name: str
    values: list[float]

    @property
    def sample_count(self) -> int:
        return len(self.values)

    @property
    def mean_ms(self) -> float | None:
        if not self.values:
            return None
        return mean(self.values)

    @property
    def std_ms(self) -> float | None:
        if len(self.values) < 2:
            return None
        return pstdev(self.values)

    @property
    def upper_bound_ms(self) -> float | None:
        baseline_mean = self.mean_ms
        baseline_std = self.std_ms
        if baseline_mean is None or baseline_std is None:
            return None
        return baseline_mean + (2 * baseline_std)


class LatencyAnomalyDetector:
    def __init__(self, min_samples: int = 2):
        self.min_samples = min_samples

    def detect(self, features: FeatureVector, baselines: dict[str, dict[str, Any] | list[float]]) -> list[dict[str, Any]]:
        findings: list[dict[str, Any]] = []

        provider_baseline = self._baseline(
            "provider_latency_ms",
            baselines.get("provider_latency", {}),
            default_service="external-provider-mock",
        )
        duration_baseline = self._baseline(
            "transaction_duration_ms",
            baselines.get("transaction_duration", {}),
            default_service="transaction-service",
        )

        provider_finding = self._compare(features.provider_latency_ms, provider_baseline)
        if provider_finding:
            findings.append(provider_finding)

        duration_finding = self._compare(features.duration_ms, duration_baseline)
        if duration_finding:
            findings.append(duration_finding)

        return findings

    def _baseline(self, metric_name: str, raw: dict[str, Any] | list[float], default_service: str) -> RollingBaseline:
        if isinstance(raw, list):
            return RollingBaseline(metric_name=metric_name, service_name=default_service, values=[float(value) for value in raw])
        return RollingBaseline(
            metric_name=metric_name,
            service_name=str(raw.get("service_name") or default_service),
            values=[float(value) for value in raw.get("values", [])],
        )

    def _compare(self, value_ms: float | None, baseline: RollingBaseline) -> dict[str, Any] | None:
        if value_ms is None or baseline.sample_count < self.min_samples:
            return None

        upper_bound = baseline.upper_bound_ms
        baseline_mean = baseline.mean_ms
        baseline_std = baseline.std_ms
        if upper_bound is None or baseline_mean is None or baseline_std is None:
            return None

        if value_ms <= upper_bound:
            return None

        std_for_score = baseline_std if baseline_std > 0 else max(baseline_mean * 0.1, 1.0)
        z_score = (value_ms - baseline_mean) / std_for_score
        return {
            "anomaly_type": "latency_anomaly",
            "score": min(max(z_score, 1.0), 5.0),
            "evidence": {
                "rule": "rolling_mean_plus_2_std",
                "metric_name": baseline.metric_name,
                "service_name": baseline.service_name,
                "value_ms": value_ms,
                "baseline_mean_ms": baseline_mean,
                "baseline_std_ms": baseline_std,
                "upper_bound_ms": upper_bound,
                "sample_count": baseline.sample_count,
            },
        }
