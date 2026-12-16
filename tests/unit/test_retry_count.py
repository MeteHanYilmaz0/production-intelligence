import pytest

from feature_pipeline.extractor import FeatureExtractor, FeatureVector
from reconstruction.transaction_reconstructor import TransactionReconstructor
from scoring.scorer import AnomalyScorer


def extract(*steps: tuple[str, int | None]) -> FeatureVector:
    events = [
        {
            "id": i,
            "created_at": "2026-01-01T00:00:00+00:00",
            "event_type": event_type,
            "status": "OK",
            "payload": {} if count is None else {"retry_count": count},
        }
        for i, (event_type, count) in enumerate(steps)
    ]
    transaction = TransactionReconstructor().reconstruct({"id": "test"}, events)
    return FeatureExtractor().extract(transaction, {}, [], [], 1)


def test_one_retry_does_not_saturate_the_retry_signal() -> None:
    features = extract(
        ("queue.consumed", 0),
        ("external_provider.call", 0),
        ("queue.consumed", 1),
        ("external_provider.call", 1),
    )

    assert features.retry_count == 1
    signals = AnomalyScorer().signal_scores({"anomaly_type": "dependency_flow_anomaly"}, features)
    assert signals["retry"] == pytest.approx(1 / 3)


@pytest.mark.parametrize(
    "steps, expected",
    [
        ([("queue.consumed", 0), ("external_provider.call", 0)], 0),
        ([("queue.consumed", 2), ("external_provider.call", 2)], 2),
        ([("queue.consumed", 1), ("queue.consumed", 2)], 2),
        ([("queue.retry_exhausted", 1)], 0),
        ([("external_provider.call", 2), ("queue.retry_exhausted", 3)], 2),
        ([("queue.retry_exhausted", 3)], 2),
        ([("external_provider.call", None)] * 3, 2),
    ],
)
def test_worker_retries(steps: list[tuple[str, int | None]], expected: int) -> None:
    assert extract(*steps).retry_count == expected
