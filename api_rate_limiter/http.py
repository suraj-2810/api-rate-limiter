"""FastAPI integrations. Identity comes from the peer or verified application state."""

import inspect
from collections.abc import Callable
from functools import wraps
from typing import Literal

from fastapi import HTTPException, Request, Response
from starlette.concurrency import run_in_threadpool
from starlette.datastructures import MutableHeaders
from starlette.responses import JSONResponse
from starlette.types import ASGIApp, Receive, Scope, Send

from .core import Decision, Rule, Store, Unavailable, evaluate, validate_bundle, validate_name
from .memory import MemoryStore


def peer(request: Request) -> str:
    return "ip:" + (request.client.host if request.client else "unknown")


def principal(request: Request) -> str:
    user_id = getattr(request.state, "user_id", None)
    return f"user:{user_id}" if user_id is not None else peer(request)


def session(request: Request) -> str:
    session_id = getattr(request.state, "session_id", None)
    if session_id is None:
        return principal(request)
    return f"session:{(principal(request), str(session_id))!r}"


class Limiter:
    def __init__(
        self,
        store: Store | None = None,
        *,
        namespace: str = "default",
        identity: Callable[[Request], str] = peer,
        status: Literal[429, 420] = 429,
    ):
        validate_name(namespace)
        if status not in (429, 420):
            raise ValueError("Use 429 or 420 for rate limit responses")
        self.store = store if store is not None else MemoryStore()
        self.namespace = namespace
        self.identity = identity
        self.status = status

    async def check(self, client: str, *rules: Rule, cost: int = 1) -> Decision:
        return await evaluate(self.store, self.namespace, client, rules, cost)

    async def _guard(self, request: Request, rules, cost) -> Decision:
        try:
            decision = await self.check(self.identity(request), *rules, cost=cost)
        except Unavailable as exc:
            raise HTTPException(
                503,
                "Rate limiter unavailable",
                headers={"Retry-After": "1", "Cache-Control": "no-store"},
            ) from exc
        request.state.rate_limit = decision
        if not decision.allowed:
            headers = decision.headers()
            headers["Cache-Control"] = "no-store"
            raise HTTPException(
                self.status,
                {
                    "error": "rate_limited",
                    "policy": decision.policy.rule.name,
                    "retry_after": int(headers["Retry-After"]),
                },
                headers=headers,
            )
        return decision

    def dependency(self, *rules: Rule, cost: int = 1):
        validate_bundle(rules, cost)

        async def guard(request: Request, response: Response) -> Decision:
            decision = await self._guard(request, rules, cost)
            response.headers.update(decision.headers())
            return decision

        return guard

    def limit(self, *rules: Rule, cost: int = 1):
        """Decorate a route declaring request: Request and response: Response."""
        guard = self.dependency(*rules, cost=cost)

        def decorate(handler):
            signature = inspect.signature(handler, eval_str=True)
            if not {"request", "response"} <= signature.parameters.keys():
                raise TypeError(
                    "Declare request: Request and response: Response on the endpoint"
                )

            @wraps(handler)
            async def limited(*args, **kwargs):
                bound = signature.bind(*args, **kwargs).arguments
                decision = await guard(bound["request"], bound["response"])
                if inspect.iscoroutinefunction(handler):
                    result = await handler(*args, **kwargs)
                else:
                    result = await run_in_threadpool(handler, *args, **kwargs)
                if isinstance(result, Response):
                    result.headers.update(decision.headers())
                return result

            limited.__signature__ = signature
            return limited

        return decorate

    async def aclose(self):
        await self.store.aclose()


class RateLimitMiddleware:
    """ASGI middleware, including for streamed responses. Exclusions are exact paths."""

    def __init__(
        self,
        app: ASGIApp,
        *,
        limiter: Limiter,
        rules: tuple[Rule, ...],
        exclude: tuple[str, ...] = (),
        cost: int = 1,
    ):
        self.app = app
        self.limiter = limiter
        self.rules = tuple(rules)
        validate_bundle(self.rules, cost)
        self.exclude = frozenset(exclude)
        self.cost = cost

    async def __call__(self, scope: Scope, receive: Receive, send: Send):
        if scope["type"] != "http" or scope["path"] in self.exclude:
            return await self.app(scope, receive, send)
        try:
            decision = await self.limiter._guard(Request(scope), self.rules, self.cost)
        except HTTPException as exc:
            return await JSONResponse(
                {"detail": exc.detail}, status_code=exc.status_code, headers=exc.headers
            )(scope, receive, send)

        async def attach(message):
            if message["type"] == "http.response.start":
                headers = MutableHeaders(scope=message)
                if "RateLimit-Limit" not in headers:
                    headers.update(decision.headers())
            await send(message)

        await self.app(scope, receive, attach)
