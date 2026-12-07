"""A small thread-safe token-bucket rate limiter."""

from __future__ import annotations

import threading
import time


class RateLimiter:
    """Limit aggregate throughput to ``rate`` bytes per second.

    All workers of one download share a limiter. The bucket allows a short
    burst (up to ~0.5 s of traffic) so that many small reads do not degrade
    into a stop-and-go pattern.
    """

    def __init__(self, rate: int, *, burst: int | None = None) -> None:
        """Initialise the token bucket with a rate and burst capacity."""
        if rate <= 0:
            raise ValueError("rate must be > 0")
        self.rate = int(rate)
        self.capacity = max(int(burst) if burst else 0, self.rate // 2, 1024)
        self._tokens = float(self.capacity)
        self._last = time.monotonic()
        self._lock = threading.Lock()

    def wait(self, amount: int) -> None:
        """Block until ``amount`` bytes may be transferred."""

        if amount <= 0:
            return
        remaining = float(amount)
        while remaining > 0:
            with self._lock:
                now = time.monotonic()
                elapsed = now - self._last
                if elapsed > 0:
                    self._tokens = min(self.capacity, self._tokens + elapsed * self.rate)
                    self._last = now
                if self._tokens >= remaining:
                    self._tokens -= remaining
                    return
                deficit = remaining - self._tokens
                # Take everything available now, then sleep for the rest.
                self._tokens = 0.0
                remaining = deficit
                sleep_for = deficit / self.rate
            # Sleep outside the lock so other workers are not serialized behind
            # a long wait; the next loop re-checks the bucket.
            time.sleep(min(sleep_for, 0.25))

    def __repr__(self) -> str:  # pragma: no cover - debugging helper
        """Return a short debug summary of the limiter settings."""
        return f"RateLimiter(rate={self.rate}, capacity={self.capacity})"
