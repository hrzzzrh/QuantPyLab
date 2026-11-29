"""单元测试: 乐咕直连客户端（token/CSRF/重试/节流），不触网络。"""

from datetime import date

import pytest

from data_ingestion.collectors.legulegu_client import (
    LeguleguRateLimited,
    LeguleguSession,
    build_token,
    extract_csrf,
)

CSRF_HTML = '<html><head><meta name="_csrf" content="abc-123"/></head></html>'


class _FakeResponse:
    def __init__(
        self, status_code=200, text="", payload=None, content_type="application/json"
    ):
        self.status_code = status_code
        self.text = text
        self._payload = payload
        self.headers = {"content-type": content_type}

    def json(self):
        return self._payload

    def raise_for_status(self):
        if self.status_code >= 400:
            raise RuntimeError(f"HTTP {self.status_code}")


class _FakeSession:
    def __init__(self, page_responses, api_responses):
        self.headers = {}
        self._page_responses = list(page_responses)
        self._api_responses = list(api_responses)
        self.page_calls = 0
        self.api_calls = 0
        self.last_headers = None

    def get(self, url, params=None, headers=None, timeout=None):
        if "/api/" in url:
            self.api_calls += 1
            self.last_headers = headers
            return self._api_responses.pop(0)
        self.page_calls += 1
        return self._page_responses.pop(0)


def test_build_token_is_md5_of_iso_date():
    assert build_token(date(2026, 11, 25)) == "e8d009afe4d01e7c84830c60fbfe5ec6"


def test_extract_csrf():
    assert extract_csrf(CSRF_HTML) == "abc-123"
    assert extract_csrf("<html></html>") is None
    assert extract_csrf("") is None


def _session(fake: _FakeSession) -> LeguleguSession:
    return LeguleguSession(session=fake, throttle_seconds=0, sleep_fn=lambda _s: None)


def test_csrf_is_fetched_once_and_reused():
    fake = _FakeSession(
        page_responses=[_FakeResponse(text=CSRF_HTML)],
        api_responses=[
            _FakeResponse(payload={"data": [1]}),
            _FakeResponse(payload={"data": [2]}),
        ],
    )
    client = _session(fake)

    assert client.get_json("/stockdata/x", "/api/a") == {"data": [1]}
    assert client.get_json("/stockdata/x", "/api/b") == {"data": [2]}

    assert fake.page_calls == 1
    assert fake.api_calls == 2
    assert fake.last_headers["X-CSRF-Token"] == "abc-123"


def test_retries_on_gateway_timeout_then_succeeds():
    sleeps: list[float] = []
    fake = _FakeSession(
        page_responses=[_FakeResponse(text=CSRF_HTML)],
        api_responses=[
            _FakeResponse(status_code=504),
            _FakeResponse(payload={"data": [1]}),
        ],
    )
    client = LeguleguSession(
        session=fake, throttle_seconds=0, sleep_fn=lambda s: sleeps.append(s)
    )

    result = client.get_json("/stockdata/x", "/api/a")

    assert result == {"data": [1]}
    assert fake.api_calls == 2
    assert sleeps  # 触发了退避


def test_refreshes_csrf_on_unauthorized():
    fake = _FakeSession(
        page_responses=[
            _FakeResponse(text=CSRF_HTML),
            _FakeResponse(text='<meta name="_csrf" content="new-token"/>'),
        ],
        api_responses=[
            _FakeResponse(status_code=401),
            _FakeResponse(payload={"data": [1]}),
        ],
    )
    client = _session(fake)

    assert client.get_json("/stockdata/x", "/api/a") == {"data": [1]}
    assert fake.page_calls == 2
    assert fake.last_headers["X-CSRF-Token"] == "new-token"


def test_raises_after_exhausting_retries():
    fake = _FakeSession(
        page_responses=[_FakeResponse(text=CSRF_HTML)],
        api_responses=[
            _FakeResponse(status_code=504),
            _FakeResponse(status_code=504),
            _FakeResponse(status_code=504),
            _FakeResponse(status_code=504),
        ],
    )
    client = LeguleguSession(
        session=fake, throttle_seconds=0, max_retries=3, sleep_fn=lambda _s: None
    )

    with pytest.raises(LeguleguRateLimited):
        client.get_json("/stockdata/x", "/api/a")


def test_non_json_response_raises_after_retries():
    fake = _FakeSession(
        page_responses=[_FakeResponse(text=CSRF_HTML)],
        api_responses=[
            _FakeResponse(text="<html>", content_type="text/html"),
            _FakeResponse(text="<html>", content_type="text/html"),
        ],
    )
    client = LeguleguSession(
        session=fake, throttle_seconds=0, max_retries=1, sleep_fn=lambda _s: None
    )

    with pytest.raises(LeguleguRateLimited):
        client.get_json("/stockdata/x", "/api/a")
