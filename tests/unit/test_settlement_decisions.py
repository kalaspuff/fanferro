"""How a consumer settles messages that failed: the retry and dead-letter policies' choices."""

from __future__ import annotations

import asyncio
import contextlib
import hashlib
import logging
from collections.abc import Awaitable, Callable
from typing import Any, Literal

import pytest

import fanferro
from fanferro._core import Payload
from fanferro.idempotency import Claim, InMemoryIdempotencyStore, idempotent
from fanferro.messages import AttributeInput
from fanferro.policies import FailureAction
from fanferro.testing import FakeDelivery, build_message, consume_until, dispatch, memory_client, peek, wait_for

# Retries wait the attempt's delay (2 s for attempt 2), leaving a message waits the longest.
_BACKOFF = fanferro.Backoff(initial=1.0, maximum=60.0, multiplier=2.0, jitter=False)


async def fails(message: fanferro.Message[Any]) -> None:
    raise ValueError("card declined")


@pytest.mark.parametrize(("action", "delay"), [("retry", 2.0), ("leave", 60.0)])
async def test_exhausted_messages_are_retried_after_the_backoff_or_left_for_its_maximum(
    action: FailureAction, delay: float
) -> None:
    result = await dispatch(
        fails,
        build_message({"id": 1}, attempt=2),
        retry=fanferro.RetryPolicy(max_attempts=2, backoff=_BACKOFF),
        dead_letter=fanferro.DeadLetterPolicy(on_exhausted=action),
        dead_letter_queue=True,
    )
    assert result.outcome == "retried"
    assert result.calls == [("nack", {"delay": delay})]


@pytest.mark.parametrize(("action", "delay"), [("retry", 2.0), ("leave", 60.0)])
async def test_messages_without_a_dead_letter_queue_are_retried_or_left_as_the_policy_says(
    action: Any, delay: float
) -> None:
    result = await dispatch(
        fails,
        build_message({"id": 1}, attempt=2),
        retry=fanferro.RetryPolicy(max_attempts=2, backoff=_BACKOFF),
        dead_letter=fanferro.DeadLetterPolicy(on_missing_queue=action),
        dead_letter_queue=False,
    )
    assert result.outcome == "retried"
    assert result.calls == [("nack", {"delay": delay})]


@pytest.mark.parametrize("include_error", [True, False])
async def test_dead_letter_details_name_the_error_only_when_the_policy_includes_it(include_error: bool) -> None:
    result = await dispatch(
        fails,
        build_message({"id": 1}, attempt=2, type="orders.created"),
        retry=fanferro.RetryPolicy(max_attempts=2),
        dead_letter=fanferro.DeadLetterPolicy(include_error=include_error),
        dead_letter_queue=True,
    )
    assert result.outcome == "dead_lettered"
    [(call, arguments)] = result.calls
    assert call == "dead_letter"
    details = arguments["details"]
    assert details["message_type"] == "orders.created"
    assert details["attempt"] == "2"
    if include_error:
        assert (details["error_type"], details["error_message"]) == ("builtins.ValueError", "card declined")
    else:
        assert "error_type" not in details
        assert "error_message" not in details


@pytest.mark.parametrize(
    "error",
    [
        ValueError("after the ack"),
        fanferro.Retry("after the ack"),
        fanferro.Requeue(),
        fanferro.Reject("after the ack"),
    ],
    ids=lambda error: type(error).__name__,
)
async def test_a_handler_that_fails_after_settling_is_counted_and_reported_but_not_settled_again(
    error: Exception,
) -> None:
    # An event that says "retry" would announce a message that is gone.
    client = memory_client()
    failures: list[fanferro.Event] = []
    client.on("message.failed", failures.append)
    consumer = client.consumer(client.queue("orders"))

    @consumer.route
    async def acks_then_fails(message: fanferro.Message[Any]) -> None:
        await message.ack()
        raise error

    result = await dispatch(consumer, {"id": 1})
    assert result.outcome == "acked"
    assert result.calls == [("ack", {})]
    assert (consumer.stats().failed, consumer.stats().retried) == (1, 0)
    [failure] = failures
    assert failure.message == "handler failed after settling the message"
    assert failure.exception is error
    assert "action" not in failure.fields


async def test_failures_count_once_each() -> None:
    client = memory_client()
    consumer = client.consumer(client.queue("orders"), retry=fanferro.RetryPolicy(backoff=_BACKOFF))
    consumer.route(fails)
    for attempt in (1, 2):
        result = await dispatch(consumer, build_message({"id": attempt}, attempt=attempt))
        assert result.outcome == "retried"
    assert consumer.stats().failed == 2


async def test_errors_classified_as_discarded_are_dropped_with_their_text_as_the_reason() -> None:
    def discard_all(error: BaseException) -> Literal["discard"]:
        return "discard"

    retry = fanferro.RetryPolicy(classify=discard_all)
    result = await dispatch(fails, {"id": 1}, retry=retry)
    assert (result.outcome, result.calls) == ("discarded", [("ack", {})])

    async def fails_silently(message: fanferro.Message[Any]) -> None:
        raise ValueError

    reasons: list[object] = []
    client = memory_client()
    client.on("message.dropped", lambda event: reasons.append(event.fields.get("reason")))
    await dispatch(fails, {"id": 1}, retry=retry, client=client)
    await dispatch(fails_silently, {"id": 2}, retry=retry, client=client)
    assert reasons == ["card declined", "discarded"]


async def _postponed(queue_name: str, attributes: dict[str, AttributeInput], *, identified: bool = True) -> list[Any]:
    """The settlement of a message whose idempotency key is claimed elsewhere."""
    store = InMemoryIdempotencyStore()
    assert await store.claim("taken", lock_ttl=60) is not None
    client = memory_client()
    consumer = client.consumer(
        client.queue(queue_name), middleware=[idempotent(store, key=lambda message: "taken", retry_delay=7)]
    )
    consumer.route(fails)
    message = build_message(
        {"id": 1}, attempt=3, attributes=attributes, group_id="g" if ".fifo" in queue_name else None
    )
    if not identified:
        message.payload = Payload(message.data, content_type=message.content_type)
    return (await dispatch(consumer, message)).calls


async def test_postponed_messages_are_copied_on_standard_queues_while_an_attribute_is_free() -> None:
    # A copy keeps the attempt (its receive is this attempt again); a nack would spend one.
    almost: dict[str, AttributeInput] = {f"a{n}": "x" for n in range(99)}
    assert await _postponed("orders", almost) == [("requeue", {"attempt": 2, "delay": 7.0})]
    with_attempt: dict[str, AttributeInput] = {**almost, "fanferro.attempt": 3}
    assert await _postponed("orders", with_attempt) == [("requeue", {"attempt": 2, "delay": 7.0})]
    # No room for fanferro.attempt, or a FIFO queue (a copy would go behind the group): the
    # message is handed back, for longer with each receive, since SQS counts them (this is the third).
    full: dict[str, AttributeInput] = {f"a{n}": "x" for n in range(100)}
    assert await _postponed("orders", full) == [("nack", {"delay": 28.0})]
    assert await _postponed("orders.fifo", {}) == [("nack", {"delay": 28.0})]
    # Without a publisher's id the copy has to carry the message's as well.
    assert await _postponed("orders", almost, identified=False) == [("nack", {"delay": 28.0})]
    del almost["a0"]
    assert await _postponed("orders", almost, identified=False) == [("requeue", {"attempt": 2, "delay": 7.0})]


@pytest.mark.parametrize("out", [False, True])
@pytest.mark.parametrize("key", ["default", "id", "hash", "body", "sqs"])
async def test_a_message_goes_back_as_a_copy_unless_its_key_is_the_sqs_id(out: bool, key: str) -> None:
    # A copy keeps message.id, also that of a message without a publisher's id, and with it the default key: going back
    # itself would only use up maxReceiveCount. A key made of sqs_message_id would be one that nobody has claimed, both
    # when the key is claimed elsewhere and when the store is out, as it may be claimed all the same.
    class Store(InMemoryIdempotencyStore):
        async def claim(self, key: str, *, lock_ttl: float) -> Claim:
            if out:
                raise ConnectionError("the store is out")
            return Claim.IN_PROGRESS

    keys: dict[str, Any] = {
        "id": lambda message: f"mine:{message.id}",
        "hash": lambda message: hashlib.sha256(message.id.encode()).hexdigest(),
        "sqs": lambda message: f"mine:{message.sqs_message_id}",
        "body": lambda message: message.json()["id"],  # an int, which this store takes as well
    }
    client = memory_client()
    consumer = client.consumer(
        client.queue("orders"),
        fails,
        middleware=[idempotent(Store(), retry_delay=7) if key == "default" else idempotent(Store(), key=keys[key])],
        retry=fanferro.RetryPolicy(strategy="requeue"),
    )
    for identified, topic in ((True, None), (False, None), (True, "orders"), (False, "orders")):
        message = build_message({"id": 1}, topic_arn=topic and f"arn:aws:sns:us-east-1:000000000000:{topic}")
        if not identified:
            message.payload = Payload(message.data, content_type=message.content_type)
        [(called, _)] = (await dispatch(consumer, message)).calls
        # A copy of what SNS wrapped does not name the id: consumers of 0.14 would not unwrap it then.
        itself = key == "sqs" or (topic and not identified and key != "body")
        assert called == ("nack" if itself else "requeue")


async def test_a_message_without_an_id_goes_back_as_a_copy_while_a_codec_cannot_ask() -> None:
    class Registry(fanferro.codecs.JsonCodec):
        def decode(self, data: bytes, target: Any, content_type: str | None) -> Any:
            raise ConnectionError("the registry is out")

    client = memory_client(codecs=[Registry()])
    consumer = client.consumer(client.queue("orders"), fails, retry=fanferro.RetryPolicy(strategy="requeue"))
    message = build_message({"id": 1})
    message.payload = Payload(message.data, content_type=message.content_type)
    [(called, _)] = (await dispatch(consumer, message)).calls
    assert called == "requeue"


@pytest.mark.parametrize(
    ("max_attempts", "on_exhausted", "receive", "delay"),
    [
        (3, "dead_letter", 1, 30),
        (3, "dead_letter", 2, 900),  # the next receive is the last attempt of any other process
        (3, "dead_letter", 3, 120),  # and the one after it none: a longer wait saves nothing
        (3, "retry", 2, 60),  # never given up
        (1, "dead_letter", 1, 30),
        (None, "dead_letter", 4, 240),
    ],
)
async def test_a_postponed_fifo_message_waits_for_the_claim_only_where_it_helps(
    max_attempts: int | None, on_exhausted: Literal["dead_letter", "retry"], receive: int, delay: float
) -> None:
    store = InMemoryIdempotencyStore()
    await store.claim("taken", lock_ttl=900)
    client = memory_client()

    async def handler(message: fanferro.Message[Any]) -> None:
        raise AssertionError("it is claimed")

    consumer = client.consumer(
        client.queue("orders.fifo"),
        handler,
        middleware=[idempotent(store, key=lambda message: "taken", lock_ttl=900, retry_delay=30)],
        retry=fanferro.RetryPolicy(max_attempts=max_attempts),
        dead_letter=fanferro.DeadLetterPolicy(on_exhausted=on_exhausted),
    )
    result = await dispatch(consumer, build_message({"id": 1}, attempt=receive, group_id="g"))
    assert result.calls == [("nack", {"delay": delay})]


@pytest.mark.parametrize(
    ("max_attempts", "lock_ttl", "retry_delay"),
    [(5, 900, 30), (3, 900, 30), (5, 3600, 1), (4, 60, 600), (8, 40_000, 5)],
)
@pytest.mark.parametrize("on_exhausted", ["dead_letter", "discard"])
async def test_a_crashed_workers_message_is_tried_again_by_a_fleet(
    max_attempts: int, lock_ttl: float, retry_delay: float, on_exhausted: Literal["dead_letter", "discard"]
) -> None:
    # Each receive of a FIFO message goes to another process, which counts the postponements of the others as
    # attempts. With the defaults the sixth receive came just as the claim ran out, 900 s after the crash: the
    # message was dead-lettered, or dropped ("discard"), although no handler but the crashed one had seen it.
    now = 0.0
    store = InMemoryIdempotencyStore(clock=lambda: now)
    await store.claim("taken", lock_ttl=lock_ttl)  # by the worker that crashed with the first receive
    handled: list[int] = []

    async def handler(message: fanferro.Message[Any]) -> None:
        handled.append(message.attempt)

    outcomes: list[object] = []
    for receive in range(2, max_attempts + 2):
        client = memory_client()
        consumer = client.consumer(
            client.queue("orders.fifo"),
            handler,
            middleware=[idempotent(store, key=lambda message: "taken", lock_ttl=lock_ttl, retry_delay=retry_delay)],
            retry=fanferro.RetryPolicy(max_attempts=max_attempts),
            dead_letter=fanferro.DeadLetterPolicy(on_exhausted=on_exhausted),
        )
        result = await dispatch(consumer, build_message({"id": 1}, attempt=receive, group_id="g"))
        outcomes.append(result.outcome)
        if result.outcome != "retried":
            break
        [(_, options)] = result.calls
        now += options["delay"]
    assert outcomes[-1] == "acked", outcomes
    assert len(handled) == 1


@pytest.mark.parametrize("error", [ValueError, fanferro.Reject])
async def test_error_texts_that_no_message_can_carry_reach_the_dead_letter_queue_escaped(
    error: type[Exception], caplog: pytest.LogCaptureFixture
) -> None:
    # The name of a file that is not UTF-8 has lone surrogates, and SQS refuses U+FFFF.
    caplog.set_level(logging.CRITICAL, logger="fanferro")  # pytest-xdist cannot send a log with them either
    client = memory_client()
    queue = client.queue("orders", dead_letter=fanferro.DeadLetterQueue("orders-dlq"))
    failed: list[fanferro.Event] = []
    client.on("message.dead_letter_failed", failed.append)
    handled: list[object] = []

    async def cannot_open(message: fanferro.Message[Any]) -> None:
        handled.append(message.body)
        raise error("cannot open 'caf\udce9\uffff.txt'")

    consumer = client.consumer(queue, wait_time=0, retry=fanferro.RetryPolicy(max_attempts=1))
    consumer.default(cannot_open)
    async with client:
        await client.provision()
        await queue.send({"id": 1})
        await consume_until(consumer, lambda: consumer.stats().engine.messages_dead_lettered == 1)
        [dead] = await peek(client.queue("orders-dlq"))
    info = dead.dead_letter_info
    assert info is not None
    assert info.error_message == "cannot open 'caf\\udce9\uffff.txt'"
    assert info.error_type == f"{error.__module__}.{error.__qualname__}"
    assert (len(handled), failed) == (1, [])


async def test_a_handler_does_not_wait_for_a_dead_letter_queue_that_is_out() -> None:
    # The consumer itself tries again for two minutes, but a handler has a slot that others could use.
    client = memory_client()
    assert client.broker is not None
    queue = client.queue("orders", dead_letter=fanferro.DeadLetterQueue("orders-dlq"))
    raised: list[BaseException] = []

    async def gives_up(message: fanferro.Message[Any]) -> None:
        try:
            await message.dead_letter("no such order")
        except fanferro.FanferroError as error:
            raised.append(error)

    consumer = client.consumer(queue, wait_time=0)
    consumer.default(gives_up)
    async with client:
        await client.provision()
        await queue.send({"id": 1})
        with client.broker.fail("sqs:SendMessage", code="ServiceUnavailable", status=503, resource="orders-dlq"):
            await consume_until(consumer, lambda: len(raised) == 1, timeout=4)


async def test_a_message_that_crashes_its_workers_is_given_up_although_a_store_postpones_it() -> None:
    # A crash leaves the claim behind, so the next worker sends the message back as a copy, which starts at receive 1.
    now, attempt = 0.0, 0
    store = InMemoryIdempotencyStore(clock=lambda: now)
    crashes = 0

    async def crash(message: fanferro.Message[Any]) -> None:
        nonlocal crashes
        crashes += 1
        raise GeneratorExit  # nothing is settled

    for _ in range(100):
        client = memory_client()
        consumer = client.consumer(
            client.queue("orders"), crash, middleware=[idempotent(store, key=lambda _: "it", lock_ttl=30)]
        )
        with contextlib.suppress(GeneratorExit):
            attempt += 1
            message = build_message({"id": 1}, attempt=attempt, receive_count=1)
            result = await dispatch(consumer, message, dead_letter_queue=True)
            if result.outcome == "dead_lettered":
                break
            [(call, options)] = result.calls
            assert call == "requeue"
            attempt, now = options["attempt"], now + options["delay"]
            continue
        await store.claim("it", lock_ttl=30)  # the middleware's clean-up did not run
    assert crashes == 10  # max_attempts, and five more


async def _retry(message: fanferro.Message[Any]) -> None:
    await message.retry()


async def _reject(message: fanferro.Message[Any]) -> None:
    raise fanferro.Reject("never")


async def _dead_letter(message: fanferro.Message[Any]) -> None:
    await message.dead_letter()


async def _dead_letter_and_fail(message: fanferro.Message[Any]) -> None:
    await message.dead_letter()
    raise ValueError("card declined")


async def _release(message: fanferro.Message[Any]) -> None:
    await message.release()


async def _leave_unsettled(message: fanferro.Message[Any]) -> None:
    pass


@pytest.mark.parametrize(
    "handler", [fails, _retry, _reject, _dead_letter, _dead_letter_and_fail, _release, _leave_unsettled]
)
@pytest.mark.parametrize("batch", [False, True])
async def test_a_message_left_after_its_last_attempt_is_run_once_more_by_another_process_only(
    handler: Callable[[fanferro.Message[Any]], Awaitable[None]], batch: bool
) -> None:
    runs: list[tuple[str, int]] = []

    def consumer(name: str) -> fanferro.Consumer:
        client = memory_client()
        consumer = client.consumer(
            client.queue("orders"),
            retry=fanferro.RetryPolicy(max_attempts=2),
            dead_letter=fanferro.DeadLetterPolicy(on_exhausted="leave", on_missing_queue="leave"),
            auto_ack=False,
        )

        if batch:

            @consumer.router.route(batch=fanferro.Batch(max_size=1))
            async def handle_batch(messages: list[fanferro.Message[Any]]) -> None:
                runs.append((name, messages[0].attempt))
                await handler(messages[0])

        else:

            @consumer.router.default
            async def handle(message: fanferro.Message[Any]) -> None:
                runs.append((name, message.attempt))
                await handler(message)

        return consumer

    first, second = consumer("first"), consumer("second")
    delivery = build_message({"id": 1}).delivery
    assert delivery is not None
    for attempt, received_by in enumerate((first, first, first, second, second, first), 1):
        message = build_message({"id": 1}, attempt=attempt)
        assert message.delivery is not None
        message.delivery.sqs_message_id = delivery.sqs_message_id  # type: ignore[misc]
        await dispatch(received_by, message, dead_letter_queue=False)
    assert runs == [("first", 1), ("first", 2), ("second", 4)]


@pytest.mark.parametrize("cause", ["no route", "body"])
async def test_a_message_that_a_process_cannot_read_is_given_up_after_its_attempts(cause: str) -> None:
    client = memory_client()
    policy = fanferro.DeadLetterPolicy(on_unroutable="retry", on_decode_error="retry")
    consumer = client.consumer(client.queue("orders"), retry=fanferro.RetryPolicy(max_attempts=2), dead_letter=policy)
    if cause == "body":

        @consumer.router.default
        async def handle(message: fanferro.Message[int]) -> None:
            raise AssertionError("the body is no number")

    delivery = build_message({"id": 1}).delivery
    assert delivery is not None
    outcomes = []
    for attempt in (1, 2, 3):
        message = build_message({"id": 1}, attempt=attempt)
        assert message.delivery is not None
        message.delivery.sqs_message_id = delivery.sqs_message_id  # type: ignore[misc]
        outcomes.append((await dispatch(consumer, message, dead_letter_queue=True)).outcome)
    assert outcomes == ["retried", "retried", "dead_lettered"]


async def test_a_handled_message_whose_delete_failed_is_handled_again_not_given_up() -> None:
    runs: list[int] = []

    async def handle(message: fanferro.Message[Any]) -> None:
        runs.append(message.attempt)
        await message.ack()

    client = memory_client()
    consumer = client.consumer(client.queue("orders"), handle, retry=fanferro.RetryPolicy(max_attempts=1))
    delivery = build_message({"id": 1}).delivery
    assert delivery is not None
    for attempt in (1, 2):
        message = build_message({"id": 1}, attempt=attempt)
        assert message.delivery is not None
        message.delivery.sqs_message_id = delivery.sqs_message_id  # type: ignore[misc]
        assert (await dispatch(consumer, message)).outcome == "acked"
    assert runs == [1, 2]


@pytest.mark.parametrize("requeue", ["raises Requeue", "calls requeue()"])
async def test_requeued_copies_stop_at_the_last_attempt_however_the_handler_asks_for_them(requeue: str) -> None:
    attempts: list[int] = []

    async def again(message: fanferro.Message[Any]) -> None:
        attempts.append(message.attempt)
        if requeue == "raises Requeue":
            raise fanferro.Requeue(delay=0)
        await message.requeue(delay=0)

    client = memory_client()
    queue = client.queue("orders", dead_letter=fanferro.DeadLetterQueue("orders-dlq"))
    async with client:
        await client.provision()
        await queue.send({"id": 1})
        consumer = client.consumer(queue, again, wait_time=1, retry=fanferro.RetryPolicy(max_attempts=3))
        await consumer.run_until_idle(idle_for=0.5, timeout=20)
        [letter] = await peek(client.queue("orders-dlq"))
    assert attempts == [1, 2, 3]
    assert letter.dead_letter_info is not None
    assert letter.dead_letter_info.reason == "retries exhausted"


@pytest.mark.parametrize(
    ("ask", "processed"),
    [("requeue", False), ("retry", False), ("dead_letter", False), ("discard", True), ("ack", True)],
)
async def test_a_message_that_was_dropped_instead_of_handed_back_is_not_marked_as_processed(
    ask: str, processed: bool
) -> None:
    # Only a handler that drops it itself is done with it: sent again, any other one runs.
    runs: list[int] = []

    async def handler(message: fanferro.Message[Any]) -> None:
        runs.append(message.attempt)
        await getattr(message, ask)()

    client = memory_client()
    consumer = client.consumer(
        client.queue("orders"),
        handler,
        middleware=[idempotent(InMemoryIdempotencyStore())],
        retry=fanferro.RetryPolicy(max_attempts=1),
        dead_letter=fanferro.DeadLetterPolicy(on_exhausted="discard", on_missing_queue="discard"),
    )
    for _ in range(2):
        result = await dispatch(consumer, build_message({"id": 1}, id="order-1"))
        assert processed or result.outcome == "discarded"
    assert len(runs) == (1 if processed else 2)


@pytest.mark.parametrize("how", ["retry", "requeue"])
async def test_a_handler_goes_on_after_it_asked_for_another_try_at_the_last_attempt(how: str) -> None:
    # The message is dead-lettered then, once, and the call does not raise.
    client = memory_client()
    queue = client.queue("orders", dead_letter=fanferro.DeadLetterQueue("orders-dlq"))
    went_on: list[str] = []

    async def handler(message: fanferro.Message[Any]) -> None:
        await getattr(message, how)()
        went_on.append(message.id)

    consumer = client.consumer(queue, handler, wait_time=1, retry=fanferro.RetryPolicy(max_attempts=1))
    async with client:
        await queue.send({"id": 1}, id="order-1")
        await consumer.run_until_idle()
        assert [message.id for message in await peek(client.queue("orders-dlq"))] == ["order-1"]
    assert (went_on, consumer.stats().failed) == (["order-1"], 0)


async def test_a_handler_that_waits_for_two_settlement_calls_at_once_counts_as_one_that_waits() -> None:
    # Counted twice, or taken off twice, it would tell the engine for good that others wait, or that none does: every
    # batch of settlements would leave too early, or only when its time is over.
    client = memory_client()
    queue = client.queue("orders")
    consumer = client.consumer(queue, wait_time=1, visibility_timeout=5, concurrency=2)
    counts: list[int] = []

    @consumer.default
    async def handle(message: fanferro.Message[Any]) -> None:
        both = asyncio.gather(message.extend(5), message.extend(6))
        await asyncio.sleep(0)
        counts.append(consumer._blocked)
        await both
        counts.append(consumer._blocked)

    async with client, consumer:
        await queue.send({"n": 1})
        await wait_for(lambda: consumer.stats().engine.messages_acked == 1)
    assert counts == [1, 0]


@pytest.mark.parametrize(
    ("group", "max_attempts", "attempt", "runs"),
    [
        (None, 5, 10, True),
        (None, 5, 11, False),
        ("g", 5, 20, True),
        ("g", 5, 21, False),
        ("g", 15, 30, True),
        ("g", 15, 31, False),
    ],
)
async def test_a_message_received_too_often_without_a_handler_is_given_up(
    group: str | None, max_attempts: int, attempt: int, runs: bool
) -> None:
    # Receives that no handler saw add up behind failing messages of a FIFO group, for as many as each of those takes.
    ran: list[int] = []
    client = memory_client()
    retry = fanferro.RetryPolicy(max_attempts=max_attempts)
    consumer = client.consumer("orders.fifo" if group else "orders", retry=retry)

    @consumer.default
    async def handle(message: fanferro.Message[Any]) -> None:
        ran.append(message.attempt)

    result = await dispatch(consumer, build_message({}, attempt=attempt, group_id=group), dead_letter_queue=True)
    assert (ran, result.outcome) == (([attempt], "acked") if runs else ([], "dead_lettered"))


async def test_a_message_that_failed_here_before_its_last_attempt_still_gets_that_one() -> None:
    # Other processes had the receives between, and handed it back unseen: only a last attempt uses a message up.
    ran: list[int] = []
    client = memory_client()
    consumer = client.consumer("orders", retry=fanferro.RetryPolicy(max_attempts=5))

    @consumer.default
    async def handle(message: fanferro.Message[Any]) -> None:
        ran.append(message.attempt)
        raise RuntimeError("no")

    for attempt in (1, 6, 7):
        message = build_message({}, attempt=attempt)
        assert isinstance(message.delivery, FakeDelivery)
        message.delivery.sqs_message_id = "the same"
        await dispatch(consumer, message, dead_letter_queue=True)
    assert ran == [1, 6]


@pytest.mark.parametrize(("call", "outcome"), [("complete", "acked"), ("release", "dead_lettered")])
async def test_a_store_that_cancels_itself_does_not_change_what_became_of_a_message(call: str, outcome: str) -> None:
    # As a driver does whose pool closes. The message was taken for one whose handler failed: one that was handled ran
    # again, and one that its handler rejected was retried.
    class Store(InMemoryIdempotencyStore):
        async def complete(self, key: str, *, ttl: float) -> None:
            raise asyncio.CancelledError

        async def release(self, key: str) -> None:
            raise asyncio.CancelledError

    async def handler(message: fanferro.Message[Any]) -> None:
        if call == "release":
            raise fanferro.Reject("never")

    client = memory_client()
    errors: list[fanferro.Event] = []
    client.on("consumer.error", errors.append)
    consumer = client.consumer(client.queue("orders"), handler, middleware=[idempotent(Store())])
    result = await dispatch(consumer, build_message({"id": 1}), dead_letter_queue=True)
    assert result.outcome == outcome
    assert [type(event.exception) for event in errors] == [RuntimeError]
