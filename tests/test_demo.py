import asyncio
import importlib

import httpx
import pytest


@pytest.mark.parametrize("status", [420, 429])
def test_console_and_probes(monkeypatch, status):
    monkeypatch.delenv("REDIS_URL", raising=False)
    monkeypatch.setenv("LIMIT_STATUS", str(status))
    import demo.app

    app = importlib.reload(demo.app).app

    async def run():
        async with app.router.lifespan_context(app):
            async with httpx.AsyncClient(
                transport=httpx.ASGITransport(app=app), base_url="http://test"
            ) as client:
                assert "Rate limit console" in (await client.get("/")).text
                assert (await client.get("/health")).status_code == 200
                rows = [await client.post("/probe/sliding") for _ in range(10)]
                assert [row.status_code for row in rows] == [200] * 6 + [status] * 4
                assert rows[-1].headers["RateLimit-Remaining"] == "0"
                assert int(rows[-1].headers["Retry-After"]) in range(1, 13)
                for kind in ("bucket", "fixed"):
                    response = await client.post(f"/probe/{kind}")
                    assert response.headers["RateLimit-Remaining"] == "5"

    asyncio.run(run())
