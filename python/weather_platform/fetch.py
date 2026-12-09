from __future__ import annotations

import time
from collections.abc import Callable, Iterable, Mapping
from typing import Any, Protocol

import requests

RETRYABLE_STATUS = frozenset({429, 500, 502, 503, 504})


class HttpResponse(Protocol):
    status_code: int
    headers: Mapping[str, str]

    def iter_content(self, chunk_size: int = 1) -> Iterable[bytes]: ...

    def close(self) -> None: ...


class HttpClient(Protocol):
    def get(self, url: str, *, headers: Mapping[str, str] | None = None) -> HttpResponse: ...


class FetchError(RuntimeError):
    def __init__(self, url: str, attempts: int, cause: BaseException | None = None):
        self.url = url
        self.attempts = attempts
        self.cause = cause
        detail = f": {cause}" if cause else ""
        super().__init__(f"failed to fetch {url} after {attempts} attempt(s){detail}")


class SourceClient:
    def __init__(
        self,
        *,
        session: requests.Session | None = None,
        timeout: float = 30.0,
        attempts: int = 3,
        backoff_seconds: float = 0.5,
        sleep: Callable[[float], None] = time.sleep,
    ) -> None:
        self.session: requests.Session = session or requests.Session()
        self.timeout = timeout
        self.attempts = attempts
        self.backoff_seconds = backoff_seconds
        self._sleep = sleep

    def get(self, url: str, *, headers: Mapping[str, str] | None = None) -> requests.Response:
        kwargs: dict[str, Any] = {"stream": True, "timeout": self.timeout}
        if headers:
            kwargs["headers"] = headers
        cause: BaseException | None = None
        for attempt in range(1, self.attempts + 1):
            try:
                response = self.session.get(url, **kwargs)
            except requests.RequestException as exc:
                cause = exc
            else:
                status = response.status_code
                if status < 400:
                    return response
                if status in RETRYABLE_STATUS:
                    response.close()
                    cause = RuntimeError(f"HTTP {status}")
                else:
                    response.close()
                    raise FetchError(url, attempt, RuntimeError(f"HTTP {status}"))

            if attempt < self.attempts:
                self._sleep(self.backoff_seconds * (2 ** (attempt - 1)))

        raise FetchError(url, self.attempts, cause)

    def close(self) -> None:
        self.session.close()
