"""Lightweight TTL cache backed by Redis DB 2 with automatic in-memory fallback."""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable
import json
from time import monotonic
from typing import Any

from chat.config import Settings
from chat.metrics import CACHE_EVENTS

try:
    import redis.asyncio as aioredis
except ImportError:  # pragma: no cover
    aioredis = None  # type: ignore[assignment]


class MetadataCache:
    """Caches slow read-only metadata listings (tables, dashboards, charts, DAGs)."""

    def __init__(self, settings: Settings) -> None:
        self._memory: dict[str, tuple[float, str]] = {}
        self._redis = None
        if settings.redis_configured and aioredis is not None:
            self._redis = aioredis.Redis(
                host=settings.redis_host,
                port=settings.redis_port,
                db=settings.redis_db,
                socket_connect_timeout=2.0,
                socket_timeout=2.0,
                decode_responses=True,
            )

    async def aclose(self) -> None:
        if self._redis is not None:
            try:
                await self._redis.aclose()
            except Exception:
                pass

    async def get_or_load(
        self,
        key: str,
        ttl_seconds: int,
        loader: Callable[[], Awaitable[dict[str, Any]]],
    ) -> dict[str, Any]:
        prefix = key.split(":", 1)[0]
        raw: str | None = None
        if self._redis is not None:
            try:
                raw = await self._redis.get(key)
            except Exception:
                raw = None
        if raw is None:
            entry = self._memory.get(key)
            if entry and monotonic() < entry[0]:
                raw = entry[1]
        if raw is not None:
            CACHE_EVENTS.labels(key_prefix=prefix, result="hit").inc()
            try:
                return json.loads(raw)
            except json.JSONDecodeError:
                pass

        CACHE_EVENTS.labels(key_prefix=prefix, result="miss").inc()
        value = await loader()
        if value.get("error"):
            return value
        encoded = json.dumps(value, ensure_ascii=False, default=str)
        self._memory[key] = (monotonic() + ttl_seconds, encoded)
        if self._redis is not None:
            try:
                await self._redis.setex(key, ttl_seconds, encoded)
            except Exception:
                pass
        return value
