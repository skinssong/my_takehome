import pytest
import requests

from weather_platform.adapters.fetch import FetchError, SourceClient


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


def test_get_streams_with_headers_and_accepts_not_modified():
    response = FakeResponse()
    client, session, sleeps = make_client([response])

    assert client.get("https://example.test/file.gz") is response
    assert session.calls == [("https://example.test/file.gz", {"stream": True, "timeout": 9})]
    assert sleeps == []

    not_modified = FakeResponse(304, chunks=())
    client, session, sleeps = make_client([not_modified])
    result = client.get("https://example.test/file.gz", headers={"If-None-Match": '"abc"'})

    assert result.status_code == 304
    assert session.calls == [
        (
            "https://example.test/file.gz",
            {"stream": True, "timeout": 9, "headers": {"If-None-Match": '"abc"'}},
        )
    ]
    assert sleeps == []

    client.close()
    assert session.closed is True


def test_retries_transient_failures_and_gives_up_on_client_errors():
    for status in (500, 429):
        first, second = FakeResponse(status), FakeResponse()
        client, _, sleeps = make_client([first, second])

        assert client.get("https://example.test/file.gz") is second
        assert first.closed is True
        assert sleeps == [0.5]

    client, _, sleeps = make_client(
        [
            requests.ConnectionError("reset"),
            requests.ConnectionError("reset again"),
            FakeResponse(),
        ]
    )
    assert client.get("https://example.test/file.gz").status_code == 200
    assert sleeps == [0.5, 1.0]

    client, session, sleeps = make_client([requests.Timeout("slow")] * 3)
    with pytest.raises(FetchError) as excinfo:
        client.get("https://example.test/file.gz")

    assert excinfo.value.attempts == 3
    assert len(session.calls) == 3
    assert sleeps == [0.5, 1.0]

    not_found = FakeResponse(404)
    client, session, sleeps = make_client([not_found])
    with pytest.raises(FetchError) as excinfo:
        client.get("https://example.test/missing.gz")

    assert excinfo.value.attempts == 1
    assert "404" in str(excinfo.value)
    assert not_found.closed is True
    assert len(session.calls) == 1
    assert sleeps == []
