import asyncio

import httpx
import pytest
from fastapi import Depends, FastAPI, Request, Response
from fastapi.responses import JSONResponse

from api_rate_limiter import Limiter, MemoryStore, RateLimitMiddleware, Rule, principal, session


def requests(app, paths):
    async def run():
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
            return [
                await client.get(path, headers={"X-Forwarded-For": f"192.0.2.{i}"})
                for i, path in enumerate(paths)
            ]

    return asyncio.run(run())


@pytest.mark.parametrize("status", [429, 420])
def test_middleware(status):
    app = FastAPI()
    app.add_middleware(
        RateLimitMiddleware,
        limiter=Limiter(status=status),
        rules=(Rule("default", 1, 30),),
        exclude=("/health",),
    )

    @app.get("/health")
    @app.get("/read")
    async def route():
        return {"ok": True}

    health, ok, blocked = requests(app, ["/health", "/read", "/read?foo=2"])
    assert "RateLimit-Limit" not in health.headers
    assert ok.status_code == 200 and ok.headers["RateLimit-Remaining"] == "0"
    assert blocked.status_code == status
    assert blocked.json()["detail"]["policy"] == "default"
    assert int(blocked.headers["Retry-After"]) > 0
    assert blocked.headers["Cache-Control"] == "no-store"


def test_routes_share_policy():
    app = FastAPI()
    limiter = Limiter()
    rule = Rule("media", 4, 10)

    @app.get("/a", dependencies=[Depends(limiter.dependency(rule))])
    async def a():
        return {}

    @app.get("/b")
    @limiter.limit(rule, cost=2)
    def b(request: Request, response: Response):
        return JSONResponse({"backend": request.state.rate_limit.backend})

    @app.get("/c")
    @limiter.limit(rule)
    async def c(request: Request, response: Response):
        return {}

    rows = requests(app, ["/a", "/b", "/c", "/a"])
    assert [r.status_code for r in rows] == [200, 200, 200, 429]
    assert rows[1].json() == {"backend": "memory"}
    assert [r.headers["RateLimit-Remaining"] for r in rows] == ["3", "1", "0", "0"]


def test_identity():
    r = Request({"type": "http", "client": ("127.0.0.1", 4000)})
    assert principal(r) == session(r) == "ip:127.0.0.1"
    r.state.user_id = 0
    assert session(r) == "user:0"
    r.state.session_id = "abc"
    assert session(r) != principal(r)


def test_capacity_returns_503():
    app = FastAPI()
    limiter = Limiter(store=MemoryStore(max_events=1))

    @app.get("/", dependencies=[Depends(limiter.dependency(Rule("limited", 5, 60)))])
    async def route():
        return {}

    assert [r.status_code for r in requests(app, ["/", "/"])] == [200, 503]
