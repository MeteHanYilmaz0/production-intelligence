from __future__ import annotations

import logging
import os
from dataclasses import dataclass

try:
    from openai import OpenAI
except Exception:  # pragma: no cover
    OpenAI = None


logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class LLMSettings:
    api_key: str | None
    base_url: str | None
    model: str
    timeout_seconds: float

    @classmethod
    def from_env(cls) -> "LLMSettings":
        timeout_raw = os.getenv("LLM_TIMEOUT_SECONDS", "8")
        try:
            timeout_seconds = float(timeout_raw)
        except ValueError:
            timeout_seconds = 8.0
        return cls(
            api_key=os.getenv("LLM_API_KEY") or os.getenv("OPENAI_API_KEY"),
            base_url=os.getenv("LLM_BASE_URL"),
            model=os.getenv("LLM_MODEL", "gpt-4o-mini"),
            timeout_seconds=timeout_seconds,
        )


class LLMClient:
    def __init__(self, settings: LLMSettings | None = None) -> None:
        self.settings = settings or LLMSettings.from_env()
        self.client = self._build_client()

    @property
    def enabled(self) -> bool:
        return self.client is not None

    def complete(self, system_prompt: str, user_prompt: str) -> str | None:
        if self.client is None:
            return None
        try:
            response = self.client.chat.completions.create(
                model=self.settings.model,
                messages=[
                    {"role": "system", "content": system_prompt},
                    {"role": "user", "content": user_prompt},
                ],
                temperature=0.2,
                timeout=self.settings.timeout_seconds,
            )
            return response.choices[0].message.content
        except Exception as exc:
            logger.warning("llm completion failed; falling back to deterministic response", exc_info=exc)
            return None

    def _build_client(self):
        if OpenAI is None or not self.settings.api_key:
            return None
        kwargs = {
            "api_key": self.settings.api_key,
            "timeout": self.settings.timeout_seconds,
        }
        if self.settings.base_url:
            kwargs["base_url"] = self.settings.base_url
        return OpenAI(**kwargs)
