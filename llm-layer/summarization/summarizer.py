from __future__ import annotations

import json
from typing import Any

from llm_client import LLMClient


class IncidentSummarizer:
    def __init__(self, client: LLMClient | None = None) -> None:
        self.client = client or LLMClient()

    def summarize(self, anomalies: list[dict[str, Any]], explanations: list[str] | None = None) -> dict[str, str]:
        prompt = (
            "Create a concise incident summary for production engineers. "
            "Include impact, evidence, likely root cause, and next action. "
            "Keep the answer under 120 words.\n\n"
            f"Input:\n{json.dumps({'anomalies': anomalies, 'explanations': explanations or []}, default=str)}"
        )
        content = self.client.complete(
            "You summarize production incidents using only the provided evidence.",
            prompt,
        )
        if content:
            return {"title": self._title(anomalies), "summary": content}

        root_causes = sorted({item.get("root_cause_category", "unknown") for item in anomalies})
        severities = sorted({item.get("severity", "unknown") for item in anomalies})
        title = self._title(anomalies)
        summary = (
            f"{len(anomalies)} anomaly signal(s) detected. "
            f"Severity levels: {', '.join(severities)}. "
            f"Likely root cause categories: {', '.join(root_causes)}. "
            "Review the highest severity anomaly evidence first, then confirm queue, deployment, and infrastructure context."
        )
        return {"title": title, "summary": summary}

    def _title(self, anomalies: list[dict[str, Any]]) -> str:
        if not anomalies:
            return "No active anomaly signals"
        highest = max(anomalies, key=lambda item: item.get("score", 0))
        return f"{highest.get('severity', 'unknown').title()} {highest.get('anomaly_type', 'anomaly').replace('_', ' ')}"
