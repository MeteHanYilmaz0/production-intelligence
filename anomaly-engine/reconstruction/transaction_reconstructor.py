from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from typing import Any


EXPECTED_FLOW = [
    "transaction.persisted",
    "queue.published",
    "queue.consumed",
    "external_provider.call",
    "transaction.status_updated",
]


@dataclass(frozen=True)
class ReconstructedTransaction:
    transaction: dict[str, Any]
    events: list[dict[str, Any]]
    telemetry_events: list[dict[str, Any]]

    @property
    def transaction_id(self) -> str:
        return str(self.transaction["id"])

    @property
    def event_types(self) -> list[str]:
        return [event["event_type"] for event in self.events]

    @property
    def status(self) -> str:
        return self.transaction.get("status", "UNKNOWN")

    def duration_ms(self) -> float | None:
        if not self.events:
            return None
        start = self.transaction.get("created_at") or self.events[0]["created_at"]
        end = self.events[-1]["created_at"]
        if isinstance(start, str):
            start = datetime.fromisoformat(start)
        if isinstance(end, str):
            end = datetime.fromisoformat(end)
        return (end - start).total_seconds() * 1000

    def trace_ids(self) -> list[str]:
        ids = {
            str(event["trace_id"])
            for event in self.events + self.telemetry_events
            if event.get("trace_id")
        }
        return sorted(ids)


class TransactionReconstructor:
    def reconstruct(
        self,
        transaction: dict[str, Any],
        events: list[dict[str, Any]],
        telemetry_events: list[dict[str, Any]] | None = None,
    ) -> ReconstructedTransaction:
        ordered = sorted(events, key=lambda item: (item["created_at"], item["id"]))
        telemetry_ordered = sorted(
            telemetry_events or [],
            key=lambda item: (item["observed_at"], item["id"]),
        )
        return ReconstructedTransaction(transaction=transaction, events=ordered, telemetry_events=telemetry_ordered)

    def expected_flow(self) -> list[str]:
        return list(EXPECTED_FLOW)
