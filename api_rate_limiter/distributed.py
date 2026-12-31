"""Optional Redis store. A network outage may switch to local enforcement."""

import logging
import time
from dataclasses import replace
from importlib.resources import files

from .core import Decision, Quota, Rule, Unavailable
from .memory import MemoryStore

log = logging.getLogger(__name__)


class RedisStore:
    def __init__(self, url: str, *, fallback: MemoryStore | None = None, cooldown: float = 3.0):
        from redis.asyncio import Redis
        from redis.asyncio.retry import Retry
        from redis.backoff import NoBackoff

        if cooldown <= 0:
            raise ValueError("cooldown must be positive")
        # A lost response may already have spent quota. Never replay the operation.
        self._redis = Redis.from_url(
            url, socket_timeout=0.5, socket_connect_timeout=0.5, retry=Retry(NoBackoff(), 0)
        )
        self._script = self._redis.register_script(
            files("api_rate_limiter").joinpath("check.lua").read_text()
        )
        self._fallback = fallback
        self._cooldown = cooldown
        self._retry_at = 0.0
        self._probing = False

    async def _local(self, entries, cost):
        if self._fallback is None:
            raise Unavailable("Redis unavailable")
        return replace(await self._fallback.take(entries, cost), backend="fallback")

    async def take(self, entries: list[tuple[str, Rule]], cost: int) -> Decision:
        from redis import exceptions as errors

        if self._probing or time.monotonic() < self._retry_at:
            return await self._local(entries, cost)
        probing = bool(self._retry_at)
        if probing:
            self._probing = True
        args = [cost]
        for _, r in entries:
            args.extend([r.algorithm, r.limit, r.period])
        try:
            values = await self._script(keys=[k for k, _ in entries], args=args)
        except (errors.AuthenticationError, errors.AuthorizationError) as exc:
            raise Unavailable("Redis access denied") from exc
        except (errors.ConnectionError, errors.TimeoutError):
            if not self._retry_at:
                log.warning(
                    "Redis unavailable, outage mode is %s",
                    "local" if self._fallback else "closed",
                )
            self._retry_at = time.monotonic() + self._cooldown
            return await self._local(entries, cost)
        except errors.RedisError as exc:
            raise Unavailable("Redis rejected the quota operation") from exc
        finally:
            if probing:
                self._probing = False
        if self._retry_at:
            log.info("Redis enforcement resumed")
            self._retry_at = 0.0
        quotas = tuple(Quota(r, *row) for (_, r), row in zip(entries, values, strict=True))
        return Decision(quotas, "redis")

    async def aclose(self):
        await self._redis.aclose()
        if self._fallback is not None:
            await self._fallback.aclose()
