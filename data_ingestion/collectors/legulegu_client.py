"""乐咕乐股直连客户端。

站点协议（2026-11 实测）：
1. ``GET {BASE}/stockdata/<slug>`` 页面的 ``<meta name="_csrf">`` 提供 CSRF token；
2. 请求参数 ``token = md5(当天日期 ISO8601)``（小写十六进制）；
3. ``GET {BASE}/api/...`` 需携带 ``X-CSRF-Token`` 与页面下发的 cookie。

站点对高频访问敏感（实测约 250 次请求后整个 IP 被网关返回 504），
因此本模块强制串行 + 节流，并对 429/502/503/504 做有限次退避重试。
"""

from __future__ import annotations

import threading
import time
from datetime import date
from hashlib import md5

import requests
from bs4 import BeautifulSoup

from utils.logger import logger

BASE_URL = "https://legulegu.com"
DEFAULT_THROTTLE_SECONDS = 2.0
_RETRY_STATUS = {429, 502, 503, 504}
_BACKOFF_SECONDS = (10, 30, 60)

DEFAULT_HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 "
        "(KHTML, like Gecko) Chrome/126.0 Safari/537.36"
    )
}


def build_token(today: date | None = None) -> str:
    """生成乐咕接口 token：当天日期的 md5（与站点前端算法一致）。"""
    target = today or date.today()
    return md5(target.isoformat().encode("utf-8")).hexdigest()


def extract_csrf(html: str) -> str | None:
    """从页面 HTML 中提取 ``meta[name=_csrf]`` 的 content。"""
    if not html:
        return None
    tag = BeautifulSoup(html, "lxml").find("meta", attrs={"name": "_csrf"})
    if tag is None:
        return None
    return tag.attrs.get("content")


class LeguleguRateLimited(RuntimeError):
    """连续重试后仍被限流。"""


class LeguleguSession:
    """带 CSRF 缓存与节流的乐咕会话。

    CSRF 在同一 session 内复用，显著减少请求数；遇到 401/403 时刷新。
    单次请求之间强制间隔 ``throttle_seconds``，避免触发站点频控。
    """

    def __init__(
        self,
        session: requests.Session | None = None,
        throttle_seconds: float = DEFAULT_THROTTLE_SECONDS,
        max_retries: int = 3,
        sleep_fn=time.sleep,
        clock=time.monotonic,
    ):
        self._session = session or self._create_session()
        self.throttle_seconds = throttle_seconds
        self.max_retries = max_retries
        self._sleep = sleep_fn
        self._clock = clock
        self._csrf: str | None = None
        self._last_request_at: float | None = None
        self._lock = threading.Lock()

    @staticmethod
    def _create_session() -> requests.Session:
        session = requests.Session()
        session.headers.update(DEFAULT_HEADERS)
        return session

    def _throttle(self) -> None:
        with self._lock:
            if self._last_request_at is not None:
                elapsed = self._clock() - self._last_request_at
                remaining = self.throttle_seconds - elapsed
                if remaining > 0:
                    self._sleep(remaining)
            self._last_request_at = self._clock()

    def _fetch_csrf(self, page_path: str) -> str:
        self._throttle()
        response = self._session.get(f"{BASE_URL}{page_path}", timeout=30)
        response.raise_for_status()
        token = extract_csrf(response.text)
        if not token:
            raise RuntimeError(f"页面未返回 _csrf: {page_path}")
        self._csrf = token
        return token

    def get_json(self, page_path: str, api_path: str, params: dict | None = None):
        """请求一个 JSON 端点；page_path 用于获取 CSRF。"""
        last_error: Exception | None = None
        for attempt in range(self.max_retries + 1):
            try:
                csrf = self._csrf or self._fetch_csrf(page_path)
                request_params = {"token": build_token(), **(params or {})}
                self._throttle()
                response = self._session.get(
                    f"{BASE_URL}{api_path}",
                    params=request_params,
                    headers={"X-CSRF-Token": csrf},
                    timeout=40,
                )
                if response.status_code in (401, 403):
                    self._csrf = None
                    raise RuntimeError(f"CSRF/token 失效: {response.status_code}")
                if response.status_code in _RETRY_STATUS:
                    raise LeguleguRateLimited(f"HTTP {response.status_code}")
                response.raise_for_status()
                if "json" not in response.headers.get("content-type", ""):
                    # 网关返回 HTML（限流页/错误页）时 CSRF 通常仍有效，不额外消耗一次页面请求
                    raise RuntimeError("响应非 JSON")
                return response.json()
            except (
                LeguleguRateLimited,
                RuntimeError,
                requests.RequestException,
            ) as exc:
                last_error = exc
                if attempt >= self.max_retries:
                    break
                backoff = _BACKOFF_SECONDS[min(attempt, len(_BACKOFF_SECONDS) - 1)]
                logger.warning(
                    f"乐咕请求失败 {api_path} ({type(exc).__name__}: {exc}), "
                    f"{backoff}s 后重试"
                )
                self._sleep(backoff)
        raise LeguleguRateLimited(
            f"乐咕接口连续失败: {api_path} ({last_error})"
        ) from last_error


def fetch_json(page_path: str, api_path: str, params: dict | None = None):
    """无状态便利函数：单次调用使用临时会话。"""
    return LeguleguSession().get_json(page_path, api_path, params)
