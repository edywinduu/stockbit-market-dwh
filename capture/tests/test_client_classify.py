from datetime import date
import json

import httpx
import pytest

from capture.client import Outcome, StockbitClient, classify_response


def test_classify_response_variants():
    assert classify_response(401) == Outcome.UNAUTHORIZED
    assert classify_response(402) == Outcome.PAYWALLED
    assert classify_response(404) == Outcome.NOT_FOUND
    assert classify_response(429) == Outcome.RETRYABLE
    assert classify_response(503) == Outcome.RETRYABLE
    assert classify_response(400) == Outcome.FATAL

    assert classify_response(
        200, {"data": {"broker_summary": {"brokers_buy": [{"netbs_broker_code": "AK"}], "brokers_sell": []}}}
    ) == Outcome.OK
    assert classify_response(
        200, {"data": {"broker_summary": {"brokers_buy": [], "brokers_sell": []}}}
    ) == Outcome.EMPTY
    assert classify_response(
        200, {"data": {"bid": [{"price": 100, "volume": 1000}], "offer": []}}, kind="orderbook"
    ) == Outcome.OK
    assert classify_response(200, {"data": {"bid": [], "offer": []}}, kind="orderbook") == Outcome.EMPTY


@pytest.mark.asyncio
async def test_stockbit_client_with_mock_transport():
    calls = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        path = request.url.path
        if "EMPTY" in path:
            return httpx.Response(200, json={"data": {"broker_summary": {"brokers_buy": [], "brokers_sell": []}}})
        if "401" in path:
            return httpx.Response(401, json={"message": "Unauthorized"})
        if "402" in path:
            return httpx.Response(402, json={"error_type": "PAYWALL"})
        if "404" in path:
            return httpx.Response(404, json={"message": "Not found"})
        if "429" in path:
            return httpx.Response(429, headers={"Retry-After": "12"}, json={"message": "Rate limit"})
        if "503" in path:
            return httpx.Response(503, text="Service Unavailable")
        if "TIMEOUT" in path:
            raise httpx.ReadTimeout("Timed out", request=request)
        return httpx.Response(
            200,
            json={"data": {"broker_summary": {"brokers_buy": [{"netbs_broker_code": "YP", "blot": 10, "bval": 1000}], "brokers_sell": []}}},
        )

    transport = httpx.MockTransport(handler)
    async with StockbitClient("Bearer test-token", transport=transport) as client:
        r_ok = await client.fetch_broksum("BBCA", date(2026, 11, 24))
        assert r_ok.outcome == Outcome.OK

        r_empty = await client.fetch_broksum("EMPTY", date(2026, 11, 24))
        assert r_empty.outcome == Outcome.EMPTY

        r_401 = await client.fetch_broksum("401", date(2026, 11, 24))
        assert r_401.outcome == Outcome.UNAUTHORIZED

        r_402 = await client.fetch_broksum("402", date(2026, 11, 24))
        assert r_402.outcome == Outcome.PAYWALLED

        r_404 = await client.fetch_broksum("404", date(2026, 11, 24))
        assert r_404.outcome == Outcome.NOT_FOUND

        r_429 = await client.fetch_broksum("429", date(2026, 11, 24))
        assert r_429.outcome == Outcome.RETRYABLE
        assert r_429.retry_after == 12.0

        r_503 = await client.fetch_broksum("503", date(2026, 11, 24))
        assert r_503.outcome == Outcome.RETRYABLE

        r_timeout = await client.fetch_broksum("TIMEOUT", date(2026, 11, 24))
        assert r_timeout.outcome == Outcome.RETRYABLE
