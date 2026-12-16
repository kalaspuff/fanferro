"""Property-based tests of the in-memory stores.

A state machine drives each store with random operations on a fake clock and compares it with a
model that has the behaviour the store documents.
"""

from __future__ import annotations

import asyncio
from collections import OrderedDict

from hypothesis import settings
from hypothesis import strategies as st
from hypothesis.stateful import RuleBasedStateMachine, invariant, precondition, rule

from fanferro.idempotency import Claim, InMemoryIdempotencyStore
from tests.helpers import examples

_KEYS = st.sampled_from([f"key-{n}" for n in range(6)])
_LOCK_TTL = 10.0
_TTL = 100.0


class IdempotencyStoreMachine(RuleBasedStateMachine):
    """The store against a model that forgets expired keys at once.

    Claims all use one lock_ttl and completions one ttl, as the middleware's do. A key the store
    forgets early (to stay within ``max_entries``) is one the model forgets too: the oldest
    completed key first, then the oldest claim, and only when the live keys exceed the bound, so a
    key that has expired never takes the place of a live one.
    """

    def __init__(self) -> None:
        super().__init__()
        self.now = 0.0
        self.max_entries = 3
        self.store = InMemoryIdempotencyStore(clock=lambda: self.now, sweep_interval=25.0, max_entries=self.max_entries)
        # Key -> (completed, deadline), in the order the store keeps them.
        self.model: OrderedDict[str, tuple[bool, float]] = OrderedDict()

    def _expire(self) -> None:
        for key, (_, until) in list(self.model.items()):
            if until <= self.now:
                del self.model[key]

    def _bound(self) -> None:
        while len(self.model) > self.max_entries:
            completed = [key for key, (done, _) in self.model.items() if done]
            del self.model[completed[0] if completed else next(iter(self.model))]

    @rule(seconds=st.sampled_from([0.5, 1.0, 5.0, 9.5, 10.0, 30.0, 99.0, 100.0, 150.0]))
    def advance(self, seconds: float) -> None:
        self.now += seconds

    @rule(key=_KEYS)
    def claim(self, key: str) -> None:
        result = asyncio.run(self.store.claim(key, lock_ttl=_LOCK_TTL))
        self._expire()
        entry = self.model.get(key)
        if entry is not None:
            expected = Claim.COMPLETED if entry[0] else Claim.IN_PROGRESS
        else:
            expected = Claim.ACQUIRED
            self.model[key] = (False, self.now + _LOCK_TTL)
            self._bound()
        assert result == expected, (key, self.now, dict(self.model))

    @precondition(lambda self: self.model)
    @rule(data=st.data())
    def complete(self, data: st.DataObject) -> None:
        key = data.draw(st.sampled_from(sorted(self.model)))
        asyncio.run(self.store.complete(key, ttl=_TTL))
        self._expire()
        self.model.pop(key, None)
        self.model[key] = (True, self.now + _TTL)
        self._bound()

    @rule(key=_KEYS)
    def release(self, key: str) -> None:
        asyncio.run(self.store.release(key))
        self._expire()
        self.model.pop(key, None)

    @invariant()
    def bounded(self) -> None:
        assert len(self.store) <= self.max_entries


IdempotencyStoreMachine.TestCase.settings = settings(max_examples=examples(200), stateful_step_count=40, deadline=None)
test_idempotency_store = IdempotencyStoreMachine.TestCase
