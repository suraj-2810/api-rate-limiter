"""One check evaluates a bundle of policies for the same request."""

import re
from dataclasses import dataclass
from hashlib import sha256
from typing import Literal, Protocol

Algorithm = Literal["sliding", "fixed", "bucket"]
Scope = Literal["client", "shared"]


class Unavailable(Exception):
    """The store cannot safely make a decision."""


def validate_name(value: str) -> None:
    if not isinstance(value, str) or not re.fullmatch(r"[a-zA-Z0-9_.-]{1,64}", value):
        raise ValueError("Use 1–64 letters, digits, dots, hyphens or underscores")


@dataclass(frozen=True, slots=True)
class Rule:
    name: str
    limit: int
    seconds: int
    algorithm: Algorithm = "sliding"
    scope: Scope = "client"

    def __post_init__(self):
        validate_name(self.name)
        if type(self.limit) is not int or not 1 <= self.limit <= 100_000:
            raise ValueError("limit must be an integer between 1 and 100000")
        if type(self.seconds) is not int or not 1 <= self.seconds <= 86400:
            raise ValueError("seconds must be an integer between 1 and 86400")
        if self.algorithm not in ("sliding", "fixed", "bucket"):
            raise ValueError("unknown algorithm")
        if self.scope not in ("client", "shared"):
            raise ValueError("unknown scope")

    @property
    def period(self):
        return self.seconds * 1000

    def key(self, namespace: str, digest: str) -> str:
        who = digest if self.scope == "client" else "all"
        return (
            f"api-rate-limiter:{{{namespace}}}:{self.name}:{self.algorithm}:{self.limit}:{self.seconds}:{who}"
        )


@dataclass(frozen=True, slots=True)
class Quota:
    rule: Rule
    remaining: int
    retry_ms: int
    reset_ms: int


@dataclass(frozen=True, slots=True)
class Decision:
    quotas: tuple[Quota, ...]
    backend: str

    @property
    def policy(self) -> Quota:
        # A retry must wait for *every* rule. On success show the tightest headroom.
        return max(self.quotas, key=lambda q: (q.retry_ms, -q.remaining / q.rule.limit))

    @property
    def allowed(self) -> bool:
        return self.policy.retry_ms == 0

    def headers(self) -> dict[str, str]:
        q = self.policy
        result = {
            "RateLimit-Limit": str(q.rule.limit),
            "RateLimit-Remaining": str(q.remaining),
            "RateLimit-Reset": str((q.reset_ms + 999) // 1000),
            "X-RateLimit-Policy": q.rule.name,
            "X-RateLimit-Scope": q.rule.scope,
        }
        if q.retry_ms:
            result["Retry-After"] = str((q.retry_ms + 999) // 1000)
        return result


class Store(Protocol):
    async def take(self, entries: list[tuple[str, Rule]], cost: int) -> Decision: ...
    async def aclose(self) -> None: ...


def validate_bundle(rules: tuple[Rule, ...], cost: int) -> None:
    if not 1 <= len(rules) <= 16 or len({r.name for r in rules}) != len(rules):
        raise ValueError("Supply 1–16 distinct policy names per check")
    if type(cost) is not int or not 1 <= cost <= min(1000, *(r.limit for r in rules)):
        raise ValueError("Cost must be a positive integer within every limit and at most 1000")


async def evaluate(
    store: Store, namespace: str, client: str, rules: tuple[Rule, ...], cost: int
) -> Decision:
    validate_bundle(rules, cost)
    if not isinstance(client, str) or not client:
        raise ValueError("A stable client identifier is required")
    digest = sha256(client.encode()).hexdigest()
    return await store.take([(r.key(namespace, digest), r) for r in rules], cost)
