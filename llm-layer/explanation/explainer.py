from __future__ import annotations

import json
from typing import Any

from llm_client import LLMClient


SYSTEM_PROMPT = """You explain distributed production incidents for engineers.
Use concrete evidence, avoid speculation, and separate likely cause from observed symptoms.
Return concise, operationally useful text."""

EXPLANATION_PROMPT_TEMPLATE = """Create an incident explanation from the production telemetry below.

Required output format:
Short explanation: 2-3 sentences explaining what happened.
Root cause reasoning: Explain why the root cause category is likely, using only the provided evidence.
Suggested action: Give one immediate action and one validation step.

Input:
anomaly_type: {anomaly_type}
metrics: {metrics}
root_cause_category: {root_cause_category}
affected_transactions: {affected_transactions}

Additional context:
{context}

Rules:
- Do not invent services, incidents, or metrics.
- Mention uncertainty when evidence is incomplete.
- Keep the full answer under 120 words.
"""


class IncidentExplainer:
    def __init__(self, client: LLMClient | None = None) -> None:
        self.client = client or LLMClient()

    def explain(self, anomaly: dict[str, Any], transaction_flow: dict[str, Any] | None, context: dict[str, Any] | None) -> str:
        prompt = self.build_prompt(anomaly, transaction_flow, context)
        completion = self.client.complete(SYSTEM_PROMPT, prompt)
        if completion:
            return completion.strip()

        return self._template_explanation(anomaly, transaction_flow, context)

    def build_prompt(self, anomaly: dict[str, Any], transaction_flow: dict[str, Any] | None, context: dict[str, Any] | None) -> str:
        return EXPLANATION_PROMPT_TEMPLATE.format(
            anomaly_type=anomaly.get("anomaly_type", "unknown"),
            metrics=json.dumps(self._extract_metrics(anomaly, transaction_flow, context), default=str),
            root_cause_category=anomaly.get("root_cause_category", "unknown"),
            affected_transactions=json.dumps(self._affected_transactions(anomaly, transaction_flow, context), default=str),
            context=json.dumps(
                {
                    "anomaly_evidence": anomaly.get("evidence", {}),
                    "transaction_flow": transaction_flow,
                    "context": context or {},
                },
                default=str,
            ),
        )

    def _extract_metrics(
        self,
        anomaly: dict[str, Any],
        transaction_flow: dict[str, Any] | None,
        context: dict[str, Any] | None,
    ) -> dict[str, Any]:
        evidence = anomaly.get("evidence", {}) or {}
        context_metrics = (context or {}).get("metrics", {})
        flow_events = (transaction_flow or {}).get("flow", [])
        provider_event = next((event for event in flow_events if event.get("event_type") == "external_provider.call"), {})
        return {
            "latency_ms": evidence.get("provider_latency_ms") or provider_event.get("latency_ms") or context_metrics.get("latency_ms"),
            "queue_depth": evidence.get("queue_depth") or context_metrics.get("queue_depth"),
            "queue_consumers": evidence.get("consumers") or context_metrics.get("queue_consumers"),
            "error_rate": evidence.get("error_rate") or context_metrics.get("error_rate"),
            "score": anomaly.get("score"),
            "severity": anomaly.get("severity"),
        }

    def _affected_transactions(
        self,
        anomaly: dict[str, Any],
        transaction_flow: dict[str, Any] | None,
        context: dict[str, Any] | None,
    ) -> list[str]:
        transaction_ids = []
        for value in [
            anomaly.get("transaction_id"),
            (transaction_flow or {}).get("transaction", {}).get("id"),
        ]:
            if value and value not in transaction_ids:
                transaction_ids.append(str(value))
        for value in (context or {}).get("affected_transactions", []):
            if value and value not in transaction_ids:
                transaction_ids.append(str(value))
        return transaction_ids

    def _template_explanation(self, anomaly: dict[str, Any], transaction_flow: dict[str, Any] | None, context: dict[str, Any] | None) -> str:
        anomaly_type = anomaly.get("anomaly_type", "unknown")
        root_cause = anomaly.get("root_cause_category", "unknown")
        severity = anomaly.get("severity", "unknown")
        evidence = anomaly.get("evidence", {})
        transaction_id = anomaly.get("transaction_id") or (transaction_flow or {}).get("transaction", {}).get("id")
        return (
            f"Short explanation: {severity} {anomaly_type} detected"
            f"{f' for transaction {transaction_id}' if transaction_id else ''}. "
            f"Key evidence: {json.dumps(evidence, default=str)}. "
            f"Root cause reasoning: The most likely root cause category is {root_cause} based on the available anomaly evidence. "
            "Suggested action: Validate the dependency timeline, queue depth, recent deployments, and infrastructure events before remediation."
        )
