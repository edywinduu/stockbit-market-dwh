import asyncio
from dataclasses import dataclass
from datetime import date
from enum import Enum
import json
import os
import random
import time
from typing import Any

import httpx

from capture import config

USER_AGENT = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
    "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/122.0.0.0 Safari/537.36"
)

FIXTURES_DIR = os.path.join(os.path.dirname(os.path.abspath(__file__)), "fixtures")


class Outcome(str, Enum):
    OK = "OK"
    EMPTY = "EMPTY"
    UNAUTHORIZED = "UNAUTHORIZED"
    PAYWALLED = "PAYWALLED"
    NOT_FOUND = "NOT_FOUND"
    RETRYABLE = "RETRYABLE"
    FATAL = "FATAL"


@dataclass
class FetchResult:
    outcome: Outcome
    data: dict[str, Any] | None = None
    status_code: int = 0
    retry_after: float | None = None
    error: str | None = None
    duration_ms: int = 0


def normalize_bearer(raw_token: str | None) -> str:
    token = (raw_token or "").strip().strip('"').strip("'")
    if not token:
        return ""
    return token if token.lower().startswith("bearer ") else f"Bearer {token}"


def build_headers(auth_header: str) -> dict[str, str]:
    return {
        "User-Agent": USER_AGENT,
        "Authorization": normalize_bearer(auth_header),
        "Accept": "application/json",
        "Origin": "https://stockbit.com",
        "Referer": "https://stockbit.com/",
    }


def _parse_retry_after(raw_val: str | None) -> float | None:
    if not raw_val:
        return None
    raw_val = raw_val.strip()
    try:
        val = float(raw_val)
        return val if val >= 0 else None
    except ValueError:
        return None


def classify_response(
    status_code: int,
    payload: dict[str, Any] | None = None,
    *,
    kind: str = "broksum",
) -> Outcome:
    if status_code == 401:
        return Outcome.UNAUTHORIZED
    if status_code == 402:
        return Outcome.PAYWALLED
    if status_code == 404:
        return Outcome.NOT_FOUND
    if status_code == 429 or 500 <= status_code < 600:
        return Outcome.RETRYABLE
    if status_code != 200:
        return Outcome.FATAL

    if not isinstance(payload, dict):
        return Outcome.EMPTY

    if str(payload.get("error_type") or "").upper() == "PAYWALL":
        return Outcome.PAYWALLED

    data = payload.get("data") or {}
    if not isinstance(data, dict):
        return Outcome.EMPTY

    if kind == "broksum":
        bs = data.get("broker_summary") or {}
        buy = bs.get("brokers_buy") or []
        sell = bs.get("brokers_sell") or []
        if not buy and not sell:
            return Outcome.EMPTY
        return Outcome.OK

    if kind == "orderbook":
        bids = data.get("bid") or []
        offers = data.get("offer") or []
        if not bids and not offers:
            return Outcome.EMPTY
        return Outcome.OK

    return Outcome.OK


class StockbitClient:
    """Async HTTP/2 Stockbit client with connection pooling and unified response classification."""

    def __init__(
        self,
        auth_header: str = "",
        *,
        workers: int | None = None,
        timeout_sec: float | None = None,
        transaction_type: str | None = None,
        broker_limit: int | None = None,
        transport: httpx.AsyncBaseTransport | None = None,
    ) -> None:
        self.auth_header = normalize_bearer(auth_header)
        max_conn = max(2, (workers or config.WORKERS) * 2)
        keepalive = max(1, workers or config.WORKERS)
        timeout = timeout_sec if timeout_sec is not None else config.HTTP_TIMEOUT_SEC
        self.transaction_type = transaction_type or config.BROKSUM_TRANSACTION_TYPE
        self.broker_limit = broker_limit if broker_limit is not None else config.BROKSUM_BROKER_LIMIT

        self._client = httpx.AsyncClient(
            http2=(transport is None),
            limits=httpx.Limits(max_connections=max_conn, max_keepalive_connections=keepalive),
            timeout=timeout,
            transport=transport,
        )

    async def __aenter__(self) -> "StockbitClient":
        return self

    async def __aexit__(self, exc_type, exc, tb) -> None:
        await self.aclose()

    async def aclose(self) -> None:
        await self._client.aclose()

    def set_auth_header(self, auth_header: str) -> None:
        self.auth_header = normalize_bearer(auth_header)

    async def _get_and_classify(
        self,
        url: str,
        *,
        params: dict[str, Any] | None,
        kind: str,
    ) -> FetchResult:
        t0 = time.monotonic()
        try:
            res = await self._client.get(url, params=params, headers=build_headers(self.auth_header))
            duration_ms = int((time.monotonic() - t0) * 1000)
            payload: dict[str, Any] | None = None
            if res.status_code == 200:
                try:
                    payload = res.json()
                except ValueError as exc:
                    return FetchResult(
                        outcome=Outcome.RETRYABLE,
                        status_code=res.status_code,
                        error=f"Invalid JSON payload: {exc}",
                        duration_ms=duration_ms,
                    )
            outcome = classify_response(res.status_code, payload, kind=kind)
            err = None if outcome in (Outcome.OK, Outcome.EMPTY) else f"HTTP {res.status_code}: {res.text[:200]}"
            return FetchResult(
                outcome=outcome,
                data=payload,
                status_code=res.status_code,
                retry_after=_parse_retry_after(res.headers.get("Retry-After")),
                error=err,
                duration_ms=duration_ms,
            )
        except (httpx.TimeoutException, httpx.ConnectError, httpx.RequestError) as exc:
            duration_ms = int((time.monotonic() - t0) * 1000)
            return FetchResult(
                outcome=Outcome.RETRYABLE,
                status_code=0,
                error=str(exc),
                duration_ms=duration_ms,
            )

    async def fetch_broksum(
        self,
        ticker: str,
        trade_date: date,
        board: str = "MARKET_BOARD_REGULER",
    ) -> FetchResult:
        date_str = trade_date.strftime("%Y-%m-%d")
        url = f"https://exodus.stockbit.com/marketdetectors/{ticker.strip().upper()}"
        params = {
            "from": date_str,
            "to": date_str,
            "transaction_type": self.transaction_type,
            "market_board": board,
            "investor_type": "INVESTOR_TYPE_ALL",
            "limit": self.broker_limit,
        }
        return await self._get_and_classify(url, params=params, kind="broksum")

    async def fetch_orderbook(self, ticker: str) -> FetchResult:
        url = f"https://exodus.stockbit.com/company-price-feed/v2/orderbook/companies/{ticker.strip().upper()}"
        return await self._get_and_classify(url, params=None, kind="orderbook")


class MockClient:
    """In-process mock Stockbit client backed by local JSON fixtures for zero-quota testing."""

    def __init__(
        self,
        auth_header: str = "Bearer mock-initial-token",
        *,
        scenario: str = "ok",
        latency_ms: tuple[int, int] = (50, 200),
    ) -> None:
        self.auth_header = normalize_bearer(auth_header)
        self.scenario = (scenario or "ok").strip().lower()
        self.latency_ms = latency_ms
        self._call_index = 0
        self._ticker_order: dict[str, int] = {}
        self._attempts: dict[tuple[str, str], int] = {}

        with open(os.path.join(FIXTURES_DIR, "broksum_gross_sample.json"), "r", encoding="utf-8") as f:
            self._broksum_fixture = json.load(f)
        with open(os.path.join(FIXTURES_DIR, "orderbook_sample.json"), "r", encoding="utf-8") as f:
            self._orderbook_fixture = json.load(f)

    async def __aenter__(self) -> "MockClient":
        return self

    async def __aexit__(self, exc_type, exc, tb) -> None:
        await self.aclose()

    async def aclose(self) -> None:
        return None

    def set_auth_header(self, auth_header: str) -> None:
        self.auth_header = normalize_bearer(auth_header)

    async def _simulate_latency(self) -> int:
        lo, hi = self.latency_ms
        if hi > 0:
            delay_ms = random.randint(lo, hi)
            await asyncio.sleep(delay_ms / 1000.0)
            return delay_ms
        return 0

    def _next_attempt(self, ticker: str, key_suffix: str) -> tuple[int, int]:
        if ticker not in self._ticker_order:
            self._ticker_order[ticker] = self._call_index
            self._call_index += 1
        key = (ticker, key_suffix)
        self._attempts[key] = self._attempts.get(key, 0) + 1
        return self._ticker_order[ticker], self._attempts[key]

    async def fetch_broksum(
        self,
        ticker: str,
        trade_date: date,
        board: str = "MARKET_BOARD_REGULER",
    ) -> FetchResult:
        duration_ms = await self._simulate_latency()
        order_idx, attempt = self._next_attempt(ticker, f"{trade_date}:{board}")
        empty_payload = {"message": "Empty", "data": {"broker_summary": {"brokers_buy": [], "brokers_sell": []}}}

        scen = self.scenario
        if scen == "ok":
            return FetchResult(Outcome.OK, data=self._broksum_fixture, status_code=200, duration_ms=duration_ms)
        if scen == "empty":
            return FetchResult(Outcome.EMPTY, data=empty_payload, status_code=200, duration_ms=duration_ms)
        if scen == "401":
            if "refreshed" not in self.auth_header.lower():
                return FetchResult(Outcome.UNAUTHORIZED, status_code=401, error="Mock 401", duration_ms=duration_ms)
            return FetchResult(Outcome.OK, data=self._broksum_fixture, status_code=200, duration_ms=duration_ms)
        if scen == "402":
            return FetchResult(Outcome.PAYWALLED, status_code=402, error="Mock 402 PAYWALL", duration_ms=duration_ms)
        if scen == "404":
            return FetchResult(Outcome.NOT_FOUND, status_code=404, error="Mock 404 Not Found", duration_ms=duration_ms)
        if scen == "429":
            if attempt == 1:
                return FetchResult(Outcome.RETRYABLE, status_code=429, retry_after=0.05, error="Mock 429", duration_ms=duration_ms)
            return FetchResult(Outcome.OK, data=self._broksum_fixture, status_code=200, duration_ms=duration_ms)
        if scen == "mixed":
            # Deterministic mix across a 20-ticker run covering OK, soft-throttle/requeue, ZERO, 429->OK, 503->FAILED, 404, 402
            slot = order_idx % 20
            if slot == 10:
                # Permanently empty -> ZERO after EMPTY_MAX_ATTEMPTS
                return FetchResult(Outcome.EMPTY, data=empty_payload, status_code=200, duration_ms=duration_ms)
            if slot in (11, 12, 13):
                # Empty on first pass (triggers requeue/soft-throttle streak), then OK
                if attempt == 1:
                    return FetchResult(Outcome.EMPTY, data=empty_payload, status_code=200, duration_ms=duration_ms)
                return FetchResult(Outcome.OK, data=self._broksum_fixture, status_code=200, duration_ms=duration_ms)
            if slot == 14:
                # Single 429 then recovers
                if attempt == 1:
                    return FetchResult(Outcome.RETRYABLE, status_code=429, retry_after=0.05, error="Mock 429", duration_ms=duration_ms)
                return FetchResult(Outcome.OK, data=self._broksum_fixture, status_code=200, duration_ms=duration_ms)
            if slot == 15:
                # Persistent 503 -> FAILED after MAX_RETRIES
                return FetchResult(Outcome.RETRYABLE, status_code=503, error="Mock 503", duration_ms=duration_ms)
            if slot == 16:
                # 404 -> NOT_FOUND & deactivated (<20% of >=20 items or small batch)
                return FetchResult(Outcome.NOT_FOUND, status_code=404, error="Mock 404", duration_ms=duration_ms)
            if slot == 19:
                # 402 at the tail -> PAYWALLED circuit breaker stops run & flushes buffer
                return FetchResult(Outcome.PAYWALLED, status_code=402, error="Mock 402 PAYWALL", duration_ms=duration_ms)
            return FetchResult(Outcome.OK, data=self._broksum_fixture, status_code=200, duration_ms=duration_ms)

        raise ValueError(f"Unknown mock scenario: {self.scenario}")

    async def fetch_orderbook(self, ticker: str) -> FetchResult:
        duration_ms = await self._simulate_latency()
        scen = self.scenario
        if scen == "402":
            return FetchResult(Outcome.PAYWALLED, status_code=402, error="Mock 402 PAYWALL", duration_ms=duration_ms)
        if scen == "404":
            return FetchResult(Outcome.NOT_FOUND, status_code=404, error="Mock 404 Not Found", duration_ms=duration_ms)
        if scen == "empty":
            return FetchResult(Outcome.EMPTY, data={"data": {"bid": [], "offer": []}}, status_code=200, duration_ms=duration_ms)
        return FetchResult(Outcome.OK, data=self._orderbook_fixture, status_code=200, duration_ms=duration_ms)
