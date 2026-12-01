import asyncio
import time

import pytest

from capture.rate_limiter import AsyncTokenBucket, AuthGate, SharedCooldown


@pytest.mark.asyncio
async def test_token_bucket_30_acquires_at_6_rps():
    bucket = AsyncTokenBucket(rate=6.0, capacity=6.0, jitter_min_ms=0, jitter_max_ms=0)
    t0 = time.monotonic()
    for _ in range(30):
        await bucket.acquire(apply_jitter=False)
    elapsed = time.monotonic() - t0
    # First 6 tokens are burst capacity; remaining 24 take 24/6 = 4.0s
    assert 3.7 <= elapsed <= 5.2


@pytest.mark.asyncio
async def test_shared_cooldown_blocks_and_releases_concurrent_workers():
    cd = SharedCooldown()
    triggered_first = cd.trigger(0.25, "test cooldown")
    triggered_second = cd.trigger(0.5, "duplicate ignored")
    assert triggered_first is True
    assert triggered_second is False
    assert cd.is_active is True

    t0 = time.monotonic()

    async def waiter():
        await cd.wait()
        return time.monotonic() - t0

    results = await asyncio.gather(waiter(), waiter(), waiter())
    assert all(r >= 0.20 for r in results)
    assert cd.is_active is False


@pytest.mark.asyncio
async def test_auth_gate_single_leader_refresh():
    gate = AuthGate()
    calls = 0

    async def refresh_fn(failed_token: str) -> str:
        nonlocal calls
        calls += 1
        await asyncio.sleep(0.05)
        return "Bearer new-token"

    tokens = await asyncio.gather(
        gate.pause_and_refresh(refresh_fn, "Bearer old"),
        gate.pause_and_refresh(refresh_fn, "Bearer old"),
        gate.pause_and_refresh(refresh_fn, "Bearer old"),
    )
    assert calls == 1
    assert tokens == ["Bearer new-token", "Bearer new-token", "Bearer new-token"]
