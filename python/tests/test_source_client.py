import pytest
import requests

from weather_platform.fetch import FetchError, SourceClient


class FakeResponse:
    def __init__(self, status=200, chunks=(b"payload",), headers=None):
        self.status_code = status
        self.headers = headers or {}
        self._chunks = chunks
        self.closed = False

    def iter_content(self, chunk_size=1):
        yield from self._chunks

    def close(self):
        self.closed = True


class FakeSession:
    def __init__(self, outcomes):
        self.outcomes = list(outcomes)
        self.calls = []
        self.closed = False

    def get(self, url, **kwargs):
        self.calls.append((url, kwargs))
        outcome = self.outcomes.pop(0)
        if isinstance(outcome, BaseException):
            raise outcome
        return outcome

    def close(self):
        self.closed = True


def make_client(outcomes, attempts=3):
    sleeps = []
    session = FakeSession(outcomes)
    client = SourceClient(
        session=session,
        timeout=9,
        attempts=attempts,
        backoff_seconds=0.5,
        sleep=sleeps.append,
    )
    return client, session, sleeps


def test_returns_the_response_with_streaming_and_timeout():
    response = FakeResponse()
    client, session, sleeps = make_client([response])

    assert client.get("https://example.test/file.gz") is response
    assert session.calls == [("https://example.test/file.gz", {"stream": True, "timeout": 9})]
    assert sleeps == []


def test_forwards_conditional_headers():
    response = FakeResponse()
    client, session, _ = make_client([response])

    result = client.get("https://example.test/file.gz", headers={"If-None-Match": '"abc"'})
    assert result is response
    assert session.calls == [
        (
            "https://example.test/file.gz",
            {"stream": True, "timeout": 9, "headers": {"If-None-Match": '"abc"'}},
        )
    ]


def test_returns_not_modified_without_retrying():
    response = FakeResponse(304, chunks=())
    client, session, sleeps = make_client([response])

    assert client.get("https://example.test/file.gz").status_code == 304
    assert len(session.calls) == 1
    assert sleeps == []


def test_retries_server_errors():
    first, second = FakeResponse(500), FakeResponse(200)
    client, _, sleeps = make_client([first, second])

    assert client.get("https://example.test/file.gz") is second
    assert first.closed is True
    assert sleeps == [0.5]


def test_retries_rate_limits():
    first, second = FakeResponse(429), FakeResponse(200)
    client, _, sleeps = make_client([first, second])

    assert client.get("https://example.test/file.gz") is second
    assert first.closed is True
    assert sleeps == [0.5]


def test_does_not_retry_not_found():
    response = FakeResponse(404)
    client, session, sleeps = make_client([response])

    with pytest.raises(FetchError) as excinfo:
        client.get("https://example.test/missing.gz")

    assert excinfo.value.attempts == 1
    assert "404" in str(excinfo.value)
    assert response.closed is True
    assert len(session.calls) == 1
    assert sleeps == []


def test_retries_connection_errors_with_backoff():
    client, session, sleeps = make_client(
        [
            requests.ConnectionError("reset"),
            requests.ConnectionError("reset again"),
            FakeResponse(200),
        ]
    )

    response = client.get("https://example.test/file.gz")

    assert response.status_code == 200
    assert len(session.calls) == 3
    assert sleeps == [0.5, 1.0]


def test_raises_after_all_attempts():
    client, session, sleeps = make_client(
        [requests.Timeout("slow"), requests.Timeout("slow"), requests.Timeout("slow")]
    )

    with pytest.raises(FetchError) as excinfo:
        client.get("https://example.test/file.gz")

    assert excinfo.value.attempts == 3
    assert len(session.calls) == 3
    assert sleeps == [0.5, 1.0]


def test_close_closes_the_session():
    client, session, _ = make_client([])

    client.close()

    assert session.closed is True
