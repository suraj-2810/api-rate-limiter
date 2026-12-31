"""Bounded, process-local store. A rejected bundle never spends quota."""

import heapq
import time
from collections import deque
from collections.abc import Callable
from dataclasses import dataclass, field
from threading import Lock

from .core import Decision, Quota, Rule, Unavailable


@dataclass(slots=True)
class _State:
    expires: int = 0
    used: int = 0
    updated: int = 0
    events: deque[int] = field(default_factory=deque)


def _ceil(n, d):
    return (n + d - 1) // d


class MemoryStore:
    def __init__(
        self,
        *,
        max_keys: int = 20_000,
        max_events: int = 500_000,
        clock: Callable[[], int] | None = None,
    ):
        if min(max_keys, max_events) < 1:
            raise ValueError("Store bounds must be positive")
        self._clock = clock or (lambda: time.time_ns() // 1_000_000)
        self._lock = Lock()
        self._states: dict[str, _State] = {}
        self._heap: list[tuple[int, str]] = []
        self._events = 0
        self._max_keys = max_keys
        self._max_events = max_events
        self._last = 0

    def _expire(self, now: int):
        while self._heap and self._heap[0][0] <= now:
            expiry, key = heapq.heappop(self._heap)
            state = self._states.get(key)
            if state is not None and state.expires == expiry:
                self._events -= len(state.events)
                del self._states[key]
        if len(self._heap) > 3 * len(self._states) + 128:
            self._heap = [(s.expires, k) for k, s in self._states.items()]
            heapq.heapify(self._heap)

    def _preview(self, state: _State, rule: Rule, now: int, cost: int) -> Quota:
        period, limit = rule.period, rule.limit
        if rule.algorithm == "fixed":
            left = limit - state.used
            reset = period - now % period
            return Quota(rule, left, reset if left < cost else 0, reset)
        if rule.algorithm == "sliding":
            events = state.events
            while events and events[0] <= now - period:
                events.popleft()
                self._events -= 1
            left = limit - len(events)
            retry = events[cost - left - 1] + period - now if cost > left else 0
            reset = events[-1] + period - now if events else 0
            return Quota(rule, left, retry, reset)
        # Debt is measured in token-milliseconds, preserving fractional refill.
        state.used = max(0, state.used - (now - state.updated) * limit)
        state.updated = now
        available = limit * period - state.used
        retry = _ceil(max(0, cost * period - available), limit)
        return Quota(rule, available // period, retry, _ceil(state.used, limit))

    async def take(self, entries: list[tuple[str, Rule]], cost: int) -> Decision:
        with self._lock:
            now = self._last = max(self._last, self._clock())
            self._expire(now)
            states = [self._states.get(k) or _State() for k, _ in entries]
            previews = tuple(
                self._preview(s, r, now, cost)
                for s, (_, r) in zip(states, entries, strict=True)
            )
            if any(q.retry_ms for q in previews):
                return Decision(previews, "memory")
            new_keys = sum(k not in self._states for k, _ in entries)
            new_events = cost * sum(r.algorithm == "sliding" for _, r in entries)
            if (
                len(self._states) + new_keys > self._max_keys
                or self._events + new_events > self._max_events
            ):
                raise Unavailable("Local quota store reached capacity")
            results = []
            for (key, rule), state, q in zip(entries, states, previews, strict=True):
                if rule.algorithm == "fixed":
                    state.used += cost
                    reset = q.reset_ms
                elif rule.algorithm == "sliding":
                    state.events.extend([now] * cost)
                    self._events += cost
                    reset = rule.period
                else:
                    state.used += cost * rule.period
                    reset = _ceil(state.used, rule.limit)
                if state.expires != now + reset:
                    state.expires = now + reset
                    heapq.heappush(self._heap, (state.expires, key))
                self._states[key] = state
                results.append(Quota(rule, q.remaining - cost, 0, reset))
            return Decision(tuple(results), "memory")

    async def aclose(self):
        pass
