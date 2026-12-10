"""Gemini transport: the generator protocol and its API client."""

import os
import time
from collections.abc import Callable
from typing import Protocol

from dotenv import load_dotenv
from google import genai
from google.genai import errors as genai_errors
from google.genai import types as genai_types

RETRYABLE_STATUS = frozenset({429, 500, 502, 503, 504})


class GeminiError(RuntimeError):
    pass


class Generator(Protocol):
    def generate(
        self, prompt: str, *, model: str, temperature: float, json_mode: bool = False
    ) -> str: ...


def api_key() -> str:
    env_file = os.environ.get("WEATHER_ENV_FILE")
    if env_file:
        load_dotenv(env_file, override=False)
    key = os.environ.get("GEMINI_API_KEY", "").strip()
    if not key:
        raise GeminiError(
            "GEMINI_API_KEY is not set; provide it in the environment or in WEATHER_ENV_FILE"
        )
    return key


def _status(exc: genai_errors.APIError) -> int | None:
    try:
        return int(getattr(exc, "code", None))
    except (TypeError, ValueError):
        return None


class GeminiClient:
    def __init__(
        self,
        api_key: str,
        *,
        attempts: int = 3,
        backoff_seconds: float = 2.0,
        min_interval: float = 0.0,
        sleep: Callable[[float], None] = time.sleep,
    ) -> None:
        self._client = genai.Client(api_key=api_key)
        self.attempts = attempts
        self.backoff_seconds = backoff_seconds
        self.min_interval = min_interval
        self._sleep = sleep
        self._last_call: float | None = None

    def _pace(self) -> None:
        if self.min_interval and self._last_call is not None:
            remaining = self.min_interval - (time.monotonic() - self._last_call)
            if remaining > 0:
                self._sleep(remaining)
        self._last_call = time.monotonic()

    def generate(
        self, prompt: str, *, model: str, temperature: float, json_mode: bool = False
    ) -> str:
        config = genai_types.GenerateContentConfig(
            temperature=temperature,
            response_mime_type="application/json" if json_mode else "text/plain",
        )
        cause: BaseException | None = None
        for attempt in range(1, self.attempts + 1):
            self._pace()
            try:
                response = self._client.models.generate_content(
                    model=model, contents=prompt, config=config
                )
            except genai_errors.APIError as exc:
                if _status(exc) in RETRYABLE_STATUS and attempt < self.attempts:
                    cause = exc
                    self._sleep(self.backoff_seconds * 2 ** (attempt - 1))
                    continue
                raise GeminiError(f"Gemini request failed: {exc}") from exc
            except ValueError as exc:
                raise GeminiError(f"Gemini request failed: {exc}") from exc
            try:
                text = response.text
            except ValueError as exc:
                raise GeminiError("Gemini returned no text") from exc
            text = (text or "").strip()
            if not text:
                raise GeminiError("Gemini returned an empty response")
            return text
        raise GeminiError(f"Gemini request failed after {self.attempts} attempts: {cause}")
