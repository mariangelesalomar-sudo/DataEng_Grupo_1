import pytest

from flights_pipeline.sources.http import HttpError, get_with_retry


class FakeResponse:
    def __init__(self, status, headers=None, text=""):
        self.status_code = status
        self.headers = headers or {}
        self.text = text


class FakeSession:
    def __init__(self, responses):
        self.responses = list(responses)
        self.calls = 0

    def get(self, url, params=None, timeout=None):
        self.calls += 1
        item = self.responses.pop(0)
        if isinstance(item, Exception):
            raise item
        return item


def test_retries_429_then_succeeds_respecting_retry_after():
    slept = []
    session = FakeSession([FakeResponse(429, {"Retry-After": "7"}), FakeResponse(200)])
    response = get_with_retry(session, "u", sleep=slept.append, backoff_seconds=1)
    assert response.status_code == 200
    assert slept == [7.0]


def test_exponential_backoff_on_server_errors():
    slept = []
    session = FakeSession([FakeResponse(503), ConnectionError("boom"), FakeResponse(200)])
    get_with_retry(session, "u", sleep=slept.append, backoff_seconds=2)
    assert slept == [2, 4]


def test_client_error_is_not_retried():
    session = FakeSession([FakeResponse(400, text="bad"), FakeResponse(200)])
    with pytest.raises(HttpError) as err:
        get_with_retry(session, "u", sleep=lambda s: None)
    assert err.value.status == 400
    assert session.calls == 1


def test_gives_up_after_max_retries():
    session = FakeSession([FakeResponse(429)] * 4)
    with pytest.raises(HttpError):
        get_with_retry(session, "u", max_retries=3, sleep=lambda s: None)
    assert session.calls == 4
