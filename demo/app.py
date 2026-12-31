import os
from contextlib import asynccontextmanager
from pathlib import Path

from fastapi import Depends, FastAPI, Request, Response
from fastapi.responses import FileResponse

from api_rate_limiter import Limiter, MemoryStore, RedisStore, Rule

url = os.getenv("REDIS_URL")
fallback = MemoryStore() if os.getenv("LOCAL_FALLBACK") == "1" else None
store = RedisStore(url, fallback=fallback) if url else MemoryStore()
limiter = Limiter(store, namespace="demo", status=int(os.getenv("LIMIT_STATUS", "429")))


@asynccontextmanager
async def lifespan(app):
    yield
    await limiter.aclose()


app = FastAPI(title="API Rate Limiter demo", lifespan=lifespan)


@app.get("/", include_in_schema=False)
async def console():
    return FileResponse(Path(__file__).with_name("console.html"))


@app.get("/health")
async def health():
    return {"status": "alive"}


def register_probe(rule: Rule):
    @app.post(
        f"/probe/{rule.algorithm}",
        name=rule.algorithm,
        dependencies=[Depends(limiter.dependency(rule))],
        responses={
            limiter.status: {"description": "Quota exhausted"},
            503: {"description": "Store unavailable"},
        },
    )
    async def probe(request: Request, response: Response):
        response.headers["Cache-Control"] = "no-store"
        return {"policy": rule.name, "backend": request.state.rate_limit.backend}


for policy in (
    Rule("search", 6, 12),
    Rule("feed", 6, 12, "bucket"),
    Rule("reports", 6, 12, "fixed"),
):
    register_probe(policy)
