import asyncio
import random
import time
from typing import Awaitable, Callable


class AsyncTokenBucket:
    """Async token bucket rate limiter with optional post-acquire random jitter."""

    def __init__(
        self,
        rate: float,
        capacity: float | None = None,
        jitter_min_ms: int = 30,
        jitter_max_ms: int = 100,
    ) -> None:
        if rate <= 0:
            raise ValueError("rate must be > 0")
        self.rate = float(rate)
        self.capacity = float(capacity if capacity is not None else max(1.0, rate))
        self.tokens = self.capacity
        self.jitter_min_ms = max(0, int(jitter_min_ms))
        self.jitter_max_ms = max(self.jitter_min_ms, int(jitter_max_ms))
        self._last_refill = time.monotonic()
        self._lock = asyncio.Lock()

    async def acquire(self, apply_jitter: bool = True) -> None:
        while True:
            async with self._lock:
                now = time.monotonic()
                elapsed = max(0.0, now - self._last_refill)
                self.tokens = min(self.capacity, self.tokens + elapsed * self.rate)
                self._last_refill = now

                if self.tokens >= 1.0:
                    self.tokens -= 1.0
                    break

                wait_sec = (1.0 - self.tokens) / self.rate

            await asyncio.sleep(wait_sec)

        if apply_jitter and self.jitter_max_ms > 0:
            jitter_sec = random.uniform(self.jitter_min_ms, self.jitter_max_ms) / 1000.0
            await asyncio.sleep(jitter_sec)


class SharedCooldown:
    """Global cooldown gate shared across all workers; ignores overlapping triggers."""

    def __init__(self) -> None:
        self._open = asyncio.Event()
        self._open.set()
        self._timer_task: asyncio.Task | None = None
        self.trigger_count: int = 0
        self.last_reason: str = ""

    @property
    def is_active(self) -> bool:
        return not self._open.is_set()

    async def wait(self) -> None:
        await self._open.wait()

    def trigger(self, seconds: float, reason: str = "") -> bool:
        if seconds <= 0 or not self._open.is_set():
            return False

        self._open.clear()
        self.trigger_count += 1
        self.last_reason = reason
        if reason:
            print(f"[COOLDOWN] Pausing all workers for {seconds:.1f}s ({reason})")

        async def _release_after() -> None:
            try:
                await asyncio.sleep(seconds)
            finally:
                self._open.set()

        self._timer_task = asyncio.create_task(_release_after())
        return True

    def cancel(self) -> None:
        if self._timer_task and not self._timer_task.done():
            self._timer_task.cancel()
        self._open.set()


class AuthGate:
    """Single-leader pause gate for HTTP 401 token refresh polling."""

    def __init__(self) -> None:
        self._open = asyncio.Event()
        self._open.set()
        self._leader_lock = asyncio.Lock()
        self.latest_token: str = ""

    @property
    def is_paused(self) -> bool:
        return not self._open.is_set()

    async def wait(self) -> None:
        await self._open.wait()

    async def pause_and_refresh(
        self,
        refresh_fn: Callable[[str], Awaitable[str | None]],
        failed_token: str,
    ) -> str | None:
        async with self._leader_lock:
            if self.latest_token and self.latest_token != failed_token:
                return self.latest_token

            self._open.clear()
            try:
                new_token = await refresh_fn(failed_token)
                if new_token:
                    self.latest_token = new_token
                return new_token
            finally:
                self._open.set()
