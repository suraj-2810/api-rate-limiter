# API Rate Limiter

A FastAPI rate limiter with three algorithms and a small local test console. Apply a rule to a route, reuse it across a group, or protect the entire application. Multiple rules in one check share a single admission decision.

## Run it

From this directory on macOS or Linux, with Python 3.11 or newer installed, run

```bash
bash run.sh
```

The launcher creates a local virtual environment, installs dependencies on first use and binds to loopback. Open [the console](http://127.0.0.1:8000) and select **Send burst × 10** on the sliding window tab. With a fresh quota, six calls should succeed and four should return 429. Wait 12 seconds and send another. Stop the server with Ctrl+C. If the port is taken, use `PORT=8100 bash run.sh`.

Inspect one response in a second terminal with

```bash
curl -i -X POST http://127.0.0.1:8000/probe/sliding
```

The console sends actual HTTP requests to the local demo. Its log holds the last 20 results per algorithm in this tab. Browser and terminal traffic from the same address share each policy. Clearing the display leaves quota intact. The docs are at [/docs](http://127.0.0.1:8000/docs) and the schema at [/openapi.json](http://127.0.0.1:8000/openapi.json).

| Endpoint | Policy | What to try |
| --- | --- | --- |
| `POST /probe/sliding` | 6 units over the preceding 12 seconds | Space the first two requests apart and watch them expire separately. |
| `POST /probe/bucket` | Capacity 6, refills 1 token every 2 seconds | After a burst, wait two seconds and spend one token. |
| `POST /probe/fixed` | 6 units per aligned 12-second interval | A burst crossing the boundary can get more than 6 successes. |
| `GET /health` | Unmetered liveness probe | This only checks that the demo process responds. |

## Use it in your API

Install the package from this checkout into your application's Python environment with `python -m pip install .`. Use `python -m pip install ".[redis]"` for shared counters. The wheel contains the library and Lua script. The demo runs from the source checkout.

### Dependency injection and grouped quotas

```python
from fastapi import Depends, FastAPI, Request, Response
from api_rate_limiter import Limiter, Rule

app = FastAPI()
gate = Limiter(namespace="catalog")
reads = Rule("reads", 60, 60)
burst = Rule("burst", 5, 2, "bucket")
service = Rule("service", 3000, 60, "fixed", scope="shared")

@app.get("/items", dependencies=[Depends(gate.dependency(reads, burst, service))])
async def items():
    return {"items": []}

@app.get("/items/export")
@gate.limit(reads, burst, service, cost=3)
async def export(request: Request, response: Response):
    return {"export": "accepted"}
```

Both routes spend from the same three budgets. An export needs three available units in **each**. A denial spends zero in this bundle. The decorator goes below the FastAPI route decorator and requires the two named parameters shown above. It works for sync and async handlers. For handlers that return a custom Response directly, use the decorator or middleware so success headers reach that response.

### App-wide middleware

```python
from fastapi import FastAPI
from api_rate_limiter import Limiter, RateLimitMiddleware, Rule

app = FastAPI()
app.add_middleware(
    RateLimitMiddleware,
    limiter=Limiter(namespace="ingress"),
    rules=(Rule("peer", 100, 60), Rule("total", 5000, 60, scope="shared")),
    exclude=("/health",),
)
```

Middleware runs before routing, including for unknown URLs. Exclusions match exact paths. Each middleware, decorator or dependency is a separate check. An earlier check still counts when a later one rejects the request. Pass related rules into the same check for all-or-nothing admission. Reusing a rule in two checks on the same request can charge twice.

### Read a decision in Python

```python
outcome = await gate.check("account:42", reads, burst, cost=2)
if not outcome.allowed:
    print(outcome.policy.rule.name, outcome.headers()["Retry-After"])
```

This consumes quota on success. In a protected handler, inspect `request.state.rate_limit` to read the most recent decision without a second charge. It includes `quotas` and `backend` (memory, redis or fallback).

## Storage and identity

- **One process.** The default memory store serializes each check with a lock. It expires idle keys on subsequent checks and bounds both keys and retained sliding-window units. Defaults are 20,000 keys and 500,000 units. If an admission would exceed either cap it returns 503. A restart clears local state, and each worker has separate counters.
- **Multiple processes.** Use a shared Redis instance and matching namespaces and rules. The Redis script uses server time, checks all limits, then charges only an admitted bundle. Fixed windows use counters, sliding windows use timestamped sorted sets, and buckets store integer refill debt. Use a dedicated key namespace and budget enough memory to avoid counter eviction. This client targets standalone Redis.
- **Choosing a key.** The default `peer` reads the ASGI client address. The launcher disables proxy header handling. Behind a proxy, configure the ASGI server to accept forwarded addresses only from your trusted proxy. `Limiter(identity=principal)` uses `request.state.user_id` with a peer fallback. `session` also includes `request.state.session_id` when available. Import these from `api_rate_limiter` and populate state through verified authentication before the check. Client-selected headers are unsuitable as trusted IDs. A SHA-256 digest keeps raw identifiers out of Redis key names, but predictable identifiers can still be guessed.
- **Policy names.** A key includes namespace, name, algorithm, limit, period and client digest or shared marker. Changing a parameter creates a fresh budget. Use different names for independent routes. A bundle accepts 1–16 distinct names. Limits are 1–100,000 units over 1–86,400 seconds. A check costs 1–1,000 units, capped by the smallest limit.

### Redis example

With a Redis server already listening locally, run

```bash
REDIS_URL=redis://127.0.0.1:6379/0 bash run.sh
```

For a separate FastAPI service, create the store once per worker and close it on shutdown.

```python
import os
from contextlib import asynccontextmanager
from fastapi import FastAPI
from api_rate_limiter import Limiter, RedisStore

gate = Limiter(RedisStore(os.environ["REDIS_URL"]), namespace="catalog")

@asynccontextmanager
async def lifespan(app):
    try:
        yield
    finally:
        await gate.aclose()

app = FastAPI(lifespan=lifespan)
```

A Redis connection failure defaults to 503. To continue with local counters, use `RedisStore(url, fallback=MemoryStore())` or set `LOCAL_FALLBACK=1` in the demo. The store probes Redis after a three-second cooldown. During fallback each worker can admit its own quota. Local and Redis usage are independent and are never merged. A timeout can occur after Redis already charged the request. Keep fallback disabled when the shared ceiling must hold.

## Response contract

| Field | Meaning |
| --- | --- |
| `RateLimit-Limit` | Maximum units for the selected policy |
| `RateLimit-Remaining` | Whole units available after the check |
| `RateLimit-Reset` | Seconds until the policy fully recovers, assuming no new traffic |
| `Retry-After` | On denial, seconds to wait until this request cost fits all rules, rounded up |
| `X-RateLimit-Policy`, `X-RateLimit-Scope` | Selected rule name and client or shared scope |

On success, headers show the rule with the smallest fraction remaining. On denial, the longest retry delay wins. Other traffic can consume the next available slot. The default denial status is 429. Use `Limiter(status=420)` or `LIMIT_STATUS=420 bash run.sh` for the reference project's convention. Store failures use 503 with a one-second retry suggestion. A blocked response looks like

```json
{"detail":{"error":"rate_limited","policy":"search","retry_after":12}}
```

## Verify

```bash
python3 -m venv .venv
.venv/bin/python -m pip install -e ".[test,redis,demo]"
.venv/bin/python -m pytest -q
.venv/bin/ruff check api_rate_limiter demo tests
TEST_REDIS_URL=redis://127.0.0.1:6379/15 .venv/bin/python -m pytest -q
```

Use a disposable Redis database for the final command. Redis integration tests skip when the variable is absent. They use random namespaces and expiring keys. The race tests send 100 two-unit checks through four independent connection pools per algorithm. Exactly 10 must succeed against a shared 20-unit quota. The GitHub Actions workflow starts a Redis service for these tests.

## Design reference

Inspired by [CarterPerez-dev's advanced API rate limiter](https://github.com/CarterPerez-dev/Cybersecurity-Projects/tree/main/PROJECTS/advanced/api-rate-limiter) and its learning modules. API Rate Limiter is an independent implementation. It uses application-verified identities, weighted requests, an interactive demo, configurable failure handling and HTTP 429 by default.
