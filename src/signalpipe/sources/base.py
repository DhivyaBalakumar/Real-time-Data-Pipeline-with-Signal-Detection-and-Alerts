"""Shared machinery for sources that poll an external API on an interval.

A source is anything with `async def stream()` that yields events forever.
`PollingSource` handles the boring parts every API poller needs:

* a fixed polling interval measured from the *start* of each poll, so a slow
  API doesn't make the schedule drift
* exponential backoff with jitter when the API errors, capped at `max_backoff_s`
* never crashing the pipeline: an exception in one poll is logged and retried
"""

from __future__ import annotations

import asyncio
import logging
import random
import time
from abc import ABC, abstractmethod
from collections.abc import AsyncIterator, Iterable
from typing import Generic, TypeVar

import httpx

T = TypeVar("T")
log = logging.getLogger(__name__)


class Source(ABC, Generic[T]):
    name: str = "source"

    @abstractmethod
    def stream(self) -> AsyncIterator[T]:
        """Yield events until cancelled."""

    async def aclose(self) -> None:  # pragma: no cover - default no-op
        return None


class PollingSource(Source[T]):
    def __init__(
        self,
        interval_s: float,
        client: httpx.AsyncClient | None = None,
        timeout_s: float = 10.0,
        max_backoff_s: float = 300.0,
    ) -> None:
        self.interval_s = interval_s
        self.max_backoff_s = max_backoff_s
        self._owns_client = client is None
        self.client = client or httpx.AsyncClient(timeout=timeout_s)
        self.failures = 0

    @abstractmethod
    async def poll(self) -> Iterable[T]:
        """Fetch once and return zero or more events."""

    def _backoff(self) -> float:
        base = min(self.max_backoff_s, self.interval_s * (2 ** min(self.failures, 10)))
        return base * (0.5 + random.random() / 2)  # "equal jitter"

    async def stream(self) -> AsyncIterator[T]:
        while True:
            started = time.monotonic()
            try:
                events = list(await self.poll())
                self.failures = 0
                for event in events:
                    yield event
                delay = max(0.0, self.interval_s - (time.monotonic() - started))
            except asyncio.CancelledError:
                raise
            except Exception as exc:  # noqa: BLE001 - a bad poll must not kill the pipeline
                self.failures += 1
                delay = self._backoff()
                log.warning("%s poll failed (%s attempt%s): %s; retrying in %.1fs",
                            self.name, self.failures, "" if self.failures == 1 else "s",
                            exc, delay)
            await asyncio.sleep(delay)

    async def aclose(self) -> None:
        if self._owns_client:
            await self.client.aclose()
