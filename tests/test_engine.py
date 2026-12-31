import asyncio
import os
import uuid
from concurrent.futures import ThreadPoolExecutor

import pytest

from api_rate_limiter import Limiter, MemoryStore, RedisStore, Rule, Unavailable


@pytest.fixture
def clock():
    return [100_000]


@pytest.fixture
def take(clock):
    limiter = Limiter(MemoryStore(clock=lambda: clock[0]))

    def run(*rules, cost=1, client="a"):
        return asyncio.run(limiter.check(client, *rules, cost=cost))

    return run


def test_sliding_expiry_and_weighted_retry(take, clock):
    r = Rule("read", 4, 10)
    take(r)
    clock[0] += 1000
    take(r, cost=3)
    assert take(r, cost=2).policy.retry_ms == 10000
    clock[0] += 9000
    assert take(r, cost=2).headers()["Retry-After"] == "1"
    assert take(r).allowed
    clock[0] += 1000
    assert take(r, cost=3).allowed


def test_fixed_boundary(take, clock):
    r = Rule("export", 1, 10, "fixed")
    clock[0] = 109999
    assert take(r).policy.reset_ms == 1
    assert not take(r).allowed
    clock[0] += 1
    assert take(r).allowed


def test_bucket_preserves_fractional_refill(take, clock):
    r = Rule("burst", 3, 1, "bucket")
    assert take(r, cost=3).policy.remaining == 0
    for elapsed in (100, 100, 133):
        clock[0] += elapsed
        assert not take(r).allowed
    assert take(r).policy.retry_ms == 1
    clock[0] += 1
    assert take(r).allowed
    clock[0] += 10000
    assert take(r).policy.remaining == 2


def test_stacked_denial_does_not_spend(take, clock):
    a = Rule("a", 1, 3)
    b = Rule("b", 1, 10)
    c = Rule("c", 2, 12)
    take(a, b)
    decision = take(a, b, c)
    assert decision.policy.rule == b
    assert decision.headers()["Retry-After"] == "10"
    assert take(c, cost=2).allowed
    clock[0] += 3000
    assert not take(a, b).allowed
    assert take(a).allowed


def test_group_and_client_isolation(take):
    group = Rule("photos", 2, 30, scope="shared")
    individual = Rule("read", 1, 30)
    assert take(group, individual).allowed
    assert not take(group, individual).allowed
    assert take(group, individual, client="b").allowed
    assert not take(group, individual, client="c").allowed


@pytest.mark.parametrize(
    "args",
    [
        ("", 1, 1),
        ("a", 0, 10),
        ("a", True, 10),
        ("a", 1, 0),
        ("a", 2, 1, "unknown"),
        ("b", 1, 1, "fixed", "user"),
    ],
)
def test_invalid_rule(args):
    with pytest.raises(ValueError):
        Rule(*args)


@pytest.mark.parametrize("cost", [0, -1, True, 1.5, 3])
def test_invalid_cost(take, cost):
    with pytest.raises(ValueError):
        take(Rule("foo", 2, 1), cost=cost)


def test_invalid_bundle(take):
    with pytest.raises(ValueError):
        take()
    with pytest.raises(ValueError):
        take(Rule("foo", 1, 2), Rule("foo", 3, 4))


def test_memory_capacity_reclaimed(clock):
    limiter = Limiter(MemoryStore(max_keys=1, max_events=2, clock=lambda: clock[0]))
    r = Rule("a", 3, 5)
    asyncio.run(limiter.check("a", r, cost=2))
    for client in ("a", "b"):
        with pytest.raises(Unavailable):
            asyncio.run(limiter.check(client, r))
    clock[0] += 5000
    assert asyncio.run(limiter.check("b", r, cost=2)).allowed


def test_thread_contention():
    limiter = Limiter()
    r = Rule("search", 10, 300)
    with ThreadPoolExecutor(max_workers=12) as pool:
        results = list(pool.map(lambda _: asyncio.run(limiter.check("a", r)), range(100)))
    assert sum(d.allowed for d in results) == 10


@pytest.mark.parametrize("local", [True, False])
def test_outage(local):
    pytest.importorskip("redis")

    async def run():
        store = RedisStore("redis://127.0.0.1:1", fallback=MemoryStore() if local else None)
        limiter = Limiter(store)
        rule = Rule("read", 1, 60)
        try:
            if local:
                assert (await limiter.check("a", rule)).backend == "fallback"
                assert not (await limiter.check("a", rule)).allowed
            else:
                with pytest.raises(Unavailable):
                    await limiter.check("a", rule)
        finally:
            await limiter.aclose()

    asyncio.run(run())


@pytest.fixture
def redis_url():
    if not os.getenv("TEST_REDIS_URL"):
        pytest.skip("Set TEST_REDIS_URL to enable the real Redis tests")
    return os.environ["TEST_REDIS_URL"]


@pytest.mark.parametrize("kind", ["sliding", "fixed", "bucket"])
def test_redis_race(redis_url, kind):
    async def run():
        namespace = uuid.uuid4().hex
        workers = [Limiter(RedisStore(redis_url), namespace=namespace) for _ in range(4)]
        rule = Rule("quota", 20, 3600, kind, scope="shared")
        try:
            # Keep the fixed-window race clear of an hourly boundary.
            if kind == "fixed":
                seconds, _ = await workers[0].store._redis.time()
                if seconds % 3600 >= 3598:
                    await asyncio.sleep(2.1)
            results = await asyncio.gather(
                *(workers[i % 4].check(str(i), rule, cost=2) for i in range(100))
            )
            assert all(d.backend == "redis" for d in results)
            assert sum(d.allowed for d in results) == 10
            assert sorted(d.policy.remaining for d in results if d.allowed) == list(
                range(0, 20, 2)
            )
        finally:
            for worker in workers:
                await worker.aclose()

    asyncio.run(run())


def test_redis_atomicity_and_expiry(redis_url):
    async def run():
        limiter = Limiter(RedisStore(redis_url), namespace=uuid.uuid4().hex)
        rules = (Rule("a", 1, 1), Rule("b", 2, 1, "bucket"), Rule("c", 3, 1, "fixed"))
        try:
            assert (await limiter.check("a", *rules)).allowed
            blocked = await limiter.check("a", *rules)
            assert not blocked.allowed and blocked.quotas[1].remaining == 1
            assert (await limiter.check("a", rules[1])).allowed
            await asyncio.sleep(1.05)
            assert (await limiter.check("a", *rules)).allowed
        finally:
            await limiter.aclose()

    asyncio.run(run())


def test_redis_recovery(redis_url, monkeypatch):
    from unittest.mock import AsyncMock

    from redis.exceptions import ConnectionError as RedisDown

    async def run():
        store = RedisStore(redis_url, fallback=MemoryStore(), cooldown=0.05)
        limiter = Limiter(store, namespace=uuid.uuid4().hex)
        rule = Rule("test", 1, 30)
        try:
            with monkeypatch.context() as patch:
                outage = AsyncMock(side_effect=RedisDown("test outage"))
                patch.setattr(store, "_script", outage)
                assert (await limiter.check("u", rule)).backend == "fallback"
                assert not (await limiter.check("u", rule)).allowed
                assert outage.await_count == 1
            await asyncio.sleep(0.06)
            result = await limiter.check("u", rule)
            assert result.backend == "redis" and result.allowed
        finally:
            await limiter.aclose()

    asyncio.run(run())
