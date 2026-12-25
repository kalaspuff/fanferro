"""Credentials that expire, and sources of them that are slow, down or wrong (ADR 0026).

Against fake sources and services (``tests/credential_sources.py``), whose credentials last a second or two: the
policy itself is tested with a paused clock in ``crates/fanferro-core/src/backend/aws/credentials_tests.rs``.
"""

from __future__ import annotations

import asyncio
import logging
import os
import signal
import subprocess
import sys
import time
from collections.abc import AsyncIterator, Iterator
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any

import pytest

import fanferro
from fanferro.events import Event
from fanferro.outbox import InMemoryOutbox, OutboxRelay
from fanferro.testing import wait_for
from tests.credential_sources import SECRET, SOURCES, Environment, FakeAws, FakeServices, running

ROOT = Path(__file__).parents[2]


@pytest.fixture(autouse=True)
def _clean_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    for name in list(os.environ):
        if name.startswith("AWS_") or name.lower().endswith("_proxy"):
            monkeypatch.delenv(name)


@pytest.fixture
def aws() -> Iterator[FakeAws]:
    with running(FakeAws(lifetime=3600)) as server:
        yield server


@pytest.fixture
def services() -> Iterator[FakeServices]:
    with running(FakeServices()) as server:
        yield server


@pytest.fixture
def environment(monkeypatch: pytest.MonkeyPatch, tmp_path: Path, aws: FakeAws) -> Environment:
    return Environment(monkeypatch.setenv, tmp_path / "home", aws)


@asynccontextmanager
async def connect(services: FakeServices, *, attempts: int = 1, **options: Any) -> AsyncIterator[fanferro.Client]:
    """A client whose events are in its ``seen``: those about credentials."""
    defaults: dict[str, Any] = {
        "region": "eu-west-1",
        "endpoint_url": services.url,
        "account_id": "123456789012",
        "provisioning": fanferro.Provisioning.assume(),
        "aws_retry": fanferro.AwsRetry(max_attempts=attempts, initial_backoff=0.01),
    }
    client = fanferro.Client(**(defaults | options))
    _SEEN.pop(id(client), None)  # of an earlier one that is gone
    client.on("credentials.*", seen_by(client).append)
    async with client:
        yield client


_SEEN: dict[int, list[Event]] = {}


def seen_by(client: fanferro.Client) -> list[Event]:
    return _SEEN.setdefault(id(client), [])


@pytest.fixture(autouse=True)
def _forget_events() -> Iterator[None]:
    yield
    _SEEN.clear()


async def told(client: fanferro.Client) -> list[str]:
    await client._flush_core_events()
    return [event.kind.value for event in seen_by(client)]


async def send(client: fanferro.Client) -> None:
    await client.queue("q").send({"n": 1})


@pytest.mark.parametrize("source", SOURCES)
async def test_calls_go_on_while_a_source_renews_its_credentials(
    source: str, environment: Environment, aws: FakeAws, services: FakeServices
) -> None:
    # Renewed at half of it: a busy Windows machine may take over a second to answer.
    aws.lifetime = 8.0
    # And any time to start a process, ask and end it: five seconds were measured. A call under way as the credentials
    # expire is then refused, and has to be sent once more with the new ones.
    slow = source == "process"
    SOURCES[source](environment)
    done = False

    async def work(client: fanferro.Client) -> None:
        while not done:
            await send(client)  # any error fails the test
            await asyncio.sleep(0.01)

    async with connect(services, attempts=2 if slow else 1) as client, asyncio.TaskGroup() as group:
        for _ in range(5):
            group.create_task(work(client))
        await wait_for(lambda: services.distinct >= 3, timeout=30)
        done = True
        assert await told(client) == []
    assert aws.most_at_once <= 1, "one load at a time, whatever the number of calls"
    assert slow or not services.refused
    if source == "sso":
        assert aws.requests.count("POST /token") == 1, "the session's token is renewed once, and kept"


@pytest.mark.parametrize("mode", ["down", "hang", "gone", "nonsense", "expired"])
@pytest.mark.parametrize("source", SOURCES)
async def test_a_source_that_fails_does_not_touch_calls_with_valid_credentials(
    source: str, mode: str, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    # A machine may be too slow to show it before the credentials expire: then they last twice as long.
    for lifetime in (4, 8, 16, 32):
        with running(FakeAws(lifetime)) as aws, running(FakeServices()) as services:
            SOURCES[source](Environment(monkeypatch.setenv, tmp_path / f"home-{lifetime}", aws))
            if await _calls_go_on_beside_a_source_that_fails(source, mode, aws, services):
                return
    pytest.fail("no call ended while the source was asked, however long the credentials were valid")


async def _calls_go_on_beside_a_source_that_fails(source: str, mode: str, aws: FakeAws, services: FakeServices) -> bool:
    """Whether calls were seen to end while the source was asked, before the credentials expired.

    What is found after that says nothing: a slow machine finds it later than a fast one.
    """
    # Two attempts, for credentials that a source hands out after they expired, and those of EC2, which stay in use past
    # their expiry while the service is away, as in the AWS SDKs. AWS takes them, but not these services: they are
    # loaded again and the call is sent once more.
    async with connect(services, attempts=2) as client:
        try:
            await send(client)
        except fanferro.FanferroError:
            if not services.refused and time.time() < aws.expires_at:
                raise
            return False
        if services.refused:  # they had expired by the time the call arrived
            return False
        expires_at = aws.expires_at
        aws.mode = mode
        asked = len(aws.requests)
        # A load without an answer lasts longer than the credentials, but for EC2, where it ends after a second.
        hangs = mode == "hang" and source != "instance"
        beside = 0  # calls that began once the source was asked for others, and ended before that load did
        while time.time() < expires_at - aws.lifetime / 8:
            source_is_asked = len(aws.requests) > asked
            try:
                async with asyncio.timeout(expires_at - time.time()):
                    await send(client)
            except TimeoutError:  # it waited for the source, or the machine is slow
                return False
            except fanferro.FanferroError:
                if time.time() < expires_at:
                    raise
                return False
            found = services.distinct, list(services.refused)
            if time.time() >= expires_at:
                return False
            assert found == (1, [])
            beside += source_is_asked and not (hangs and await told(client))
            await asyncio.sleep(0.01)
        assert set(await told(client)) <= {"credentials.load_failed"}
        valid = [event.fields["valid"] for event in seen_by(client)]
        expired = time.time() >= expires_at
        # Once as it starts, however many calls there are, and once more if a load failed after the expiry.
        assert valid in ([], [True]) or (expired and valid in ([False], [True, False]))
        if not beside:
            return False
        aws.lifetime, aws.mode = 3600, "ok"
        # Well past it, as the clocks of Python 3.12 on Windows go in steps of 16 ms.
        await wait_for(lambda: time.time() > expires_at + 0.1, timeout=60)
        await send(client)
        assert services.distinct == 2
        # The second attempt hides no call that was signed with credentials known to have expired.
        assert source == "instance" or services.keys[0] not in services.refused
        return True


async def test_all_services_share_one_load(environment: Environment, aws: FakeAws, services: FakeServices) -> None:
    environment.use_container()
    async with connect(services, account_id=None, large_payloads=fanferro.LargePayloads("payloads")) as client:
        await asyncio.gather(
            client.queue("q").send({"n": 1}),
            client.queue("q").send("x" * 2_000_000),
            client.topic("t").publish({"n": 1}),
        )
        assert services.calls["SendMessage"] == 2
        assert services.calls["Publish"] == services.calls["GetCallerIdentity"] == services.calls["S3"] == 1
    assert (aws.loads, services.distinct) == (1, 1)


@pytest.mark.parametrize("mode", ["down", "hang"])
async def test_an_application_under_load_does_not_notice_an_outage_of_the_source(
    mode: str, environment: Environment, aws: FakeAws, services: FakeServices
) -> None:
    """The short outage: over before the credentials expire. The long one is the next test."""
    aws.lifetime = 6.0
    environment.use_container()
    events: list[Event] = []
    handled = 0
    async with connect(services) as client:
        client.on("*", events.append)
        queue = client.queue("q")
        relay = OutboxRelay(client, outbox := InMemoryOutbox(), poll_interval=0.05)

        async def handle(message: fanferro.Message[Any]) -> None:
            nonlocal handled
            await asyncio.sleep(3)  # longer than the visibility timeout: the lease is extended
            handled += 1

        client.consumer(queue, handle, concurrency=20, visibility_timeout=2, wait_time=1)
        run = asyncio.create_task(client.run(install_signal_handlers=False))
        slowest = 0.0
        started = time.monotonic()
        while (now := time.monotonic()) < started + 8:
            aws.mode = mode if 1 < now - started < 4.5 else "ok"
            await asyncio.gather(queue.send({"n": 1}), _add(outbox, queue))
            slowest = max(slowest, time.monotonic() - now)
            await asyncio.sleep(0.2)
        await wait_for(lambda: handled == services.sent and services.deleted == services.sent)
        health = client.health()
        assert health.ready()
        assert health.healthy()
        client.stop()
        await run
        assert (await told(client)).count("credentials.load_failed") <= 1
    assert slowest < 1
    assert not services.lapsed
    assert not services.refused
    assert services.distinct >= 2
    noisy = [
        event
        for event in events
        if event.level >= logging.WARNING and event.kind.category not in ("credentials", "config")
    ]
    assert not noisy, [str(event) for event in noisy]
    assert relay.state == "stopped"


async def _add(outbox: InMemoryOutbox, queue: fanferro.Queue) -> None:
    outbox.add(await queue.prepare({"n": 2}))


@pytest.mark.parametrize("mode", ["down", "hang"])
async def test_an_application_recovers_by_itself_from_an_outage_that_outlasts_the_credentials(
    mode: str, environment: Environment, aws: FakeAws, services: FakeServices
) -> None:
    aws.lifetime = 2.0
    environment.use_container()
    async with connect(services) as client:
        queue = client.queue("q")
        relay = OutboxRelay(client, outbox := InMemoryOutbox(), poll_interval=0.05)
        handled = 0

        async def handle(message: fanferro.Message[Any]) -> None:
            nonlocal handled
            handled += 1

        # A consumer that is to give up on errors that don't pass: this one passes.
        consumer = client.consumer(queue, handle, wait_time=1, max_receive_failures=2)
        run = asyncio.create_task(client.run(install_signal_handlers=False))
        await _add(outbox, queue)
        await wait_for(lambda: handled == 1)
        aws.mode = mode
        await asyncio.sleep(4)  # past the expiry
        await _add(outbox, queue)
        await asyncio.sleep(1)
        assert client.health().healthy(), "a restart would not help"
        aws.mode, aws.lifetime = "ok", 3600
        # At most a request that hangs is waited for, and a rest of the consumer.
        await wait_for(lambda: handled == 2, timeout=30)
        await wait_for(lambda: client.health().ready())
        kinds = await told(client)
        # A request that hung may have been answered in time after all: then no load failed.
        assert kinds.count("credentials.recovered") == (1 if kinds or mode == "down" else 0)
        assert kinds.count("credentials.load_failed") <= 2
        assert consumer.state == "running"
        client.stop()
        await run
    assert not outbox.abandoned
    assert relay.state == "stopped"


async def test_a_call_that_is_given_up_leaves_the_load_to_the_others(
    environment: Environment, aws: FakeAws, services: FakeServices
) -> None:
    aws.mode = "hang"
    environment.use_container()
    async with connect(services) as client:
        first = asyncio.create_task(send(client))
        await wait_for(lambda: len(aws.requests) == 1)
        others = [asyncio.create_task(send(client)) for _ in range(5)]
        await asyncio.sleep(0.05)
        first.cancel()
        with pytest.raises(asyncio.CancelledError):
            await first
        aws.mode = "ok"
        await asyncio.gather(*others)
        assert (len(aws.requests), aws.loads) == (1, 1)


# Windows tries a refused connection to this host again for two seconds: the SDK's connect timeout ends first.
UNREACHABLE = "(could not be reached|did not answer in time)" if sys.platform == "win32" else "could not be reached"
SAYS_A_SECRET = f"import sys; sys.stderr.write('{SECRET}'); print('{SECRET}'); sys.exit("


@pytest.mark.parametrize(
    ("source", "mode", "retryable", "says"),
    [
        (None, "ok", False, "no source provides any"),
        ("missing", "ok", False, "profile `nowhere` was not defined"),
        ("container", "down", True, r"the container credentials endpoint at 127\.0\.0\.1:\d+ answered 500"),
        ("container", "denied", False, r"the container credentials endpoint at 127\.0\.0\.1:\d+ answered 403"),
        ("container", "gone", True, r"the container credentials endpoint at 127\.0\.0\.1:\d+ could not be reached"),
        ("container", "nonsense", False, r"the container .* answered something else than credentials"),
        ("web-identity", "down", True, r"AWS STS at 127\.0\.0\.1:\d+ answered 500"),
        ("web-identity", "denied", False, "403 AccessDenied: Not authorized to perform sts:AssumeRoleWithWebIdentity"),
        ("assumed-role", "denied", False, "403 AccessDenied: Not authorized to perform sts:AssumeRole"),
        ("assumed-role", "skewed", True, "403 SignatureDoesNotMatch: Signature expired: 2026"),
        ("instance", "down", True, r"the EC2 instance metadata service at 127\.0\.0\.1:\d+ answered 500"),
        ("instance", "nonsense", True, r"could not read what the EC2 .* service at 127\.0\.0\.1:\d+ answered"),
        ("web-identity", "proxy", True, r"AWS STS at 127\.0\.0\.1:\d+ answered 403 without an error of AWS's"),
        ("sso", "proxy", True, r"\(SSO\) at 127\.0\.0\.1:\d+ answered 403 without an error of AWS's"),
        ("sso-token-expired", "proxy", True, r"\(SSO\) at 127\.0\.0\.1:\d+ answered 403 without an error"),
        ("container", "proxy", False, r"the container credentials endpoint at 127\.0\.0\.1:\d+ answered 403"),
        ("sso", "denied", False, "run `aws sso login`"),
        ("sso-token-expired", "down", True, r"\(SSO\) at 127\.0\.0\.1:\d+ answered 500"),
        ("sso-token-expired", "gone", True, r"\(SSO\) at 127\.0\.0\.1:\d+ could not be reached"),
        ("sso-expired", "ok", False, "run `aws sso login`"),
        ("sso-legacy-signed-out", "ok", False, "run `aws sso login`"),
        ("unreachable", "ok", True, f"the container credentials endpoint at .* {UNREACHABLE}"),
        (
            "url-without-scheme",
            "ok",
            True,
            "is the .* complete, such as `http://` in AWS_CONTAINER_CREDENTIALS_FULL_URI",
        ),
        ("forbidden-url", "ok", False, "AWS_CONTAINER_CREDENTIALS_FULL_URI .* cannot be used"),
        ("no-token-file", "ok", False, "a file with a token .* cannot be read"),
        ("process-fails", "ok", False, "credential_process failed: it ended with exit (status|code): 3"),
        ("process-babbles", "ok", False, "credential_process failed: it printed something else than credentials"),
    ],
)
async def test_failures_say_what_to_do_and_no_secret(
    source: str | None,
    mode: str,
    retryable: bool,
    says: str,
    environment: Environment,
    aws: FakeAws,
    services: FakeServices,
) -> None:
    aws.mode = mode
    match source:
        case None:
            pass
        case "missing":
            environment.config("[profile other]\nregion = eu-west-1\n")
            environment.setenv("AWS_PROFILE", "nowhere")
        case "unreachable":
            environment.setenv("AWS_CONTAINER_CREDENTIALS_FULL_URI", f"http://127.0.0.1:1/creds?id={SECRET}")
        case "url-without-scheme":
            environment.setenv("AWS_CONTAINER_CREDENTIALS_FULL_URI", "127.0.0.1:1234")
        case "forbidden-url":
            environment.setenv("AWS_CONTAINER_CREDENTIALS_FULL_URI", f"http://192.0.2.1/creds?id={SECRET}")
        case "no-token-file":
            environment.use_web_identity()
            environment.setenv("AWS_WEB_IDENTITY_TOKEN_FILE", str(environment.home / "gone"))
        case "sso-token-expired":  # it can be renewed, by the service that does not answer now
            environment.use_sso(expires_in=-60)
        case "sso-expired":
            environment.use_sso()
            for path in (environment.home / ".aws" / "sso" / "cache").iterdir():
                path.unlink()
        case "sso-legacy-signed-out":  # a profile without an sso-session section
            environment.config(
                "[profile app]\nsso_region = eu-west-1\nsso_start_url = https://corp.awsapps.com/start\n"
                "sso_account_id = 123456789012\nsso_role_name = app\n"
            )
            environment.setenv("AWS_PROFILE", "app")
        case "process-fails":
            environment.use_process(SAYS_A_SECRET + "3)")
        case "process-babbles":
            environment.use_process(SAYS_A_SECRET + "0)")
        case _:
            SOURCES[source](environment)
    async with connect(services) as client:
        with pytest.raises(fanferro.AwsError, match=says) as caught:
            await send(client)
        error = caught.value
        assert error.retryable is retryable
        assert isinstance(error, fanferro.AccessDeniedError) is not retryable
        assert await told(client) == ["credentials.load_failed"]
        for text in (str(error), repr(error), str(seen_by(client)[0]), seen_by(client)[0].message):
            assert SECRET not in text
            assert "\n" not in text
        assert "{" not in str(error), "no dump of Rust structures"
        assert not services.requests
        environment.setenv("AWS_ACCESS_KEY_ID", "AKIANOW")
        environment.setenv("AWS_SECRET_ACCESS_KEY", "now")
        await send(client)


async def test_a_call_tries_again_while_the_source_starts(
    environment: Environment, aws: FakeAws, services: FakeServices
) -> None:
    # `down` for longer than one load, whose three requests the SDK sends within about two seconds.
    aws.mode = "down"
    environment.use_container()
    async with connect(services, attempts=5) as client:
        call = asyncio.create_task(send(client))
        await wait_for(lambda: len(aws.requests) >= 4)
        aws.mode = "ok"
        await call
    assert services.sent == 1


@pytest.mark.parametrize("refusal", ["ExpiredToken", "InvalidClientTokenId"])
async def test_refused_credentials_are_loaded_again_once(
    refusal: str, environment: Environment, aws: FakeAws, services: FakeServices
) -> None:
    services.refusal = refusal
    environment.use_container()
    async with connect(services, attempts=2) as client:
        await send(client)
        services.revoked.update(services.keys)
        services.requests.clear()
        await asyncio.gather(*(send(client) for _ in range(10)))
        assert (aws.loads, services.distinct) == (2, 2)
        assert len(services.requests) == 10 + len(services.refused) <= 20
    async with connect(services, attempts=2) as client:
        await send(client)
        services.revoked.update(services.keys)
        await client.topic("t").publish({"n": 1})
        assert (aws.loads, services.distinct) == (4, 4)


async def test_a_refusal_of_every_credential_does_not_hammer_the_source(
    environment: Environment, aws: FakeAws, services: FakeServices
) -> None:
    # As STS, the source hands out new keys at each load; AWS refuses them all.
    services.refusal = "InvalidClientTokenId"
    environment.use_container()
    async with connect(services, attempts=4) as client:
        await send(client)
        services.refuse_all = True
        started = time.monotonic()
        for _ in range(10):
            errors = await asyncio.gather(*(send(client) for _ in range(20)), return_exceptions=True)
            assert all(isinstance(error, fanferro.AccessDeniedError) for error in errors), errors
        # The first, one for the refusal, and more only on a machine so slow that the rest of 10 s passed.
        assert aws.loads <= 2 + (time.monotonic() - started) / 10


async def test_retries_for_want_of_credentials_take_nothing_from_the_retry_quota(
    environment: Environment, aws: FakeAws, services: FakeServices
) -> None:
    """The quota is enough for about 350 retries, fewer than these calls need in all."""
    environment.use_container()
    async with connect(services, attempts=10) as client:
        for _ in range(5):
            aws.mode = "down"
            services.revoked.update(services.keys)  # nor does the retry after a refusal
            aws.requests.clear()
            calls = [asyncio.create_task(send(client)) for _ in range(100)]
            await wait_for(lambda: len(aws.requests) >= 7)  # two failed loads, of three requests each
            aws.mode = "ok"
            await asyncio.gather(*calls)
        assert len(services.refused) > 350


async def test_refused_credentials_that_the_source_repeats_end_the_call(
    environment: Environment, services: FakeServices
) -> None:
    services.revoked.add("AKIAOLD")
    # The chain's: they are asked for once more, which brings the same.
    environment.setenv("AWS_ACCESS_KEY_ID", "AKIAOLD")
    environment.setenv("AWS_SECRET_ACCESS_KEY", "old")
    async with connect(services, attempts=4) as client:
        for requests in (2, 3):
            with pytest.raises(fanferro.AccessDeniedError, match="ExpiredToken") as caught:
                await send(client)
            assert not caught.value.retryable
            assert len(services.requests) == requests
    # Static ones: never.
    services.requests.clear()
    async with connect(services, attempts=4, credentials=fanferro.Credentials("AKIAOLD", "old")) as client:
        with pytest.raises(fanferro.AccessDeniedError) as caught:
            await send(client)
        assert not caught.value.retryable
        assert len(services.requests) == 1


async def test_expired_credentials_are_no_reason_to_give_up_while_the_source_is_down(
    environment: Environment, aws: FakeAws, services: FakeServices
) -> None:
    """AWS refuses them before their time (a revoked session), and the source cannot give others."""
    environment.use_container()
    async with connect(services, attempts=2) as client:
        await send(client)
        services.revoked.update(services.keys)
        aws.mode = "gone"
        with pytest.raises(fanferro.AwsError, match=r"the container .* could not be reached") as caught:
            await send(client)
        assert caught.value.retryable
        aws.mode = "ok"
        await send(client)


async def test_a_client_keeps_the_profile_that_it_started_with(
    environment: Environment, aws: FakeAws, services: FakeServices
) -> None:
    aws.lifetime = 2.0
    environment.config(
        "[profile a]\nrole_arn = arn:aws:iam::123456789012:role/a\nsource_profile = base\n"
        "[profile base]\naws_access_key_id = AKIABASE\naws_secret_access_key = base\n"
        "[profile b]\naws_access_key_id = AKIAB\naws_secret_access_key = b\n"
    )
    environment.setenv("AWS_PROFILE", "a")
    async with connect(services) as client:
        environment.setenv("AWS_PROFILE", "b")  # for another client
        async with connect(services) as other:
            await send(other)
        await send(client)
        await asyncio.sleep(2.5)
        await send(client)
    assert services.keys[0] == "AKIAB"
    assert "AKIAB" not in services.keys[1:]
    assert services.distinct == 3


async def test_renewed_credentials_are_never_those_of_another_source(
    environment: Environment, aws: FakeAws, services: FakeServices
) -> None:
    """A tool writes the profile's file anew: for a moment, it is empty."""
    aws.lifetime = 3.0
    environment.use_assumed_role()
    environment.setenv("AWS_CONTAINER_CREDENTIALS_FULL_URI", f"{aws.url}/creds")  # what comes after the profile
    config = environment.home / ".aws" / "config"
    async with connect(services, attempts=1) as client:
        await send(client)
        text = config.read_text(encoding="utf-8")
        config.write_text("", encoding="utf-8")
        await asyncio.sleep(2.2)
        await send(client)  # starts a load
        await wait_for(lambda: "GET /creds" in aws.requests)
        await asyncio.sleep(1.2)  # past the expiry
        with pytest.raises(fanferro.AwsError, match="works with those of the AWS profile") as caught:
            await send(client)
        assert caught.value.retryable
        accepted = set(services.keys)
        config.write_text(text, encoding="utf-8")
        await send(client)
    assert len(accepted) == 1
    assert services.distinct == 2


async def test_a_retry_whose_visibility_change_is_refused_keeps_its_delay(
    environment: Environment, services: FakeServices
) -> None:
    environment.use_container()
    async with connect(services, attempts=3) as client:

        async def handle(message: fanferro.Message[Any]) -> None:
            services.revoked.update(services.keys)
            raise fanferro.Retry(delay=2)

        await send(client)
        client.consumer(client.queue("q"), handle, wait_time=1, visibility_timeout=60)
        run = asyncio.create_task(client.run(install_signal_handlers=False))
        await wait_for(lambda: bool(services.refused) and services.visible_in("message-1") < 3)
        client.stop()
        await run


async def test_keys_renewed_in_the_credentials_file_are_read(environment: Environment, services: FakeServices) -> None:
    def write(key: str) -> None:
        text = f"[default]\naws_access_key_id = {key}\naws_secret_access_key = secret\n"
        (environment.home / ".aws" / "credentials").write_text(text, encoding="utf-8")

    write("AKIAOLD")
    async with connect(services, attempts=2) as client:
        await send(client)
        services.revoked.add("AKIAOLD")
        write("AKIANEW")
        await send(client)
    assert services.keys == ["AKIAOLD", "AKIANEW"]


async def test_requests_for_metadata_and_this_host_pass_by_the_proxy(
    environment: Environment, aws: FakeAws, services: FakeServices, monkeypatch: pytest.MonkeyPatch
) -> None:
    environment.use_container()
    with running(FakeServices()) as proxy:
        for name in ("HTTP_PROXY", "HTTPS_PROXY", "ALL_PROXY"):
            environment.setenv(name, proxy.url)
        # Those of SQS do go to the proxy, which answers them itself here.
        async with connect(services) as client:
            await send(client)
        assert (aws.loads, proxy.requests) == (1, ["AmazonSQS.SendMessage"])


async def test_the_clients_endpoint_is_not_that_of_sts(
    environment: Environment, services: FakeServices, monkeypatch: pytest.MonkeyPatch
) -> None:
    environment.use_web_identity()
    monkeypatch.delenv("AWS_ENDPOINT_URL_STS")
    with running(FakeServices()) as proxy:
        environment.setenv("HTTPS_PROXY", proxy.url)  # so that nothing leaves this host
        async with connect(services) as client:
            with pytest.raises(fanferro.AwsError):
                await send(client)
        assert set(proxy.requests) == {"CONNECT sts.eu-west-1.amazonaws.com:443"}
    assert not services.requests


async def test_a_process_that_hangs_blocks_nobody_else(environment: Environment, services: FakeServices) -> None:
    environment.use_process("import time; time.sleep(3)")
    static = fanferro.Credentials("AKIASTATIC", "static")
    async with connect(services) as hanging, connect(services, credentials=static) as other:
        # More than there are runtime threads.
        calls = [asyncio.create_task(send(hanging)) for _ in range(32)]
        await asyncio.sleep(0.2)
        async with asyncio.timeout(1):
            await send(other)
        for error in await asyncio.gather(*calls, return_exceptions=True):
            assert "credential_process" in str(error)


SCRIPT = """
import asyncio, sys, fanferro

async def main():
    async with fanferro.Client(
        region="eu-west-1", endpoint_url=sys.argv[1], provisioning=fanferro.Provisioning.assume(),
        account_id="123456789012",
    ) as client:
        queue = client.queue("q")
        await queue.send({"n": 1})
        print("ready", flush=True)
        await asyncio.to_thread(sys.stdin.readline)
        await queue.send({"n": 1})
    print("done", flush=True)

asyncio.run(main())
"""


def _run(services: FakeServices) -> subprocess.Popen[str]:
    return subprocess.Popen(
        [sys.executable, "-c", SCRIPT, services.url],
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        encoding="utf-8",
        cwd=ROOT,
    )


@pytest.mark.skipif(sys.platform == "win32", reason="Windows has no SIGSTOP")
def test_a_process_frozen_past_the_expiry_works_at_its_first_call(
    environment: Environment, aws: FakeAws, services: FakeServices
) -> None:
    # As AWS Lambda freezes a function between two invocations.
    aws.lifetime = 1.5
    environment.use_container()
    with _run(services) as process:
        assert process.stdin is not None
        assert process.stdout is not None
        assert process.stdout.readline() == "ready\n"
        os.kill(process.pid, signal.SIGSTOP)
        time.sleep(1.6)
        process.stdin.write("\n")
        process.stdin.flush()
        os.kill(process.pid, signal.SIGCONT)
        assert process.stdout.readline() == "done\n"
    assert process.returncode == 0
    assert (services.distinct, services.refused) == (2, [])


def test_the_process_ends_while_a_load_hangs(environment: Environment, aws: FakeAws, services: FakeServices) -> None:
    aws.lifetime = 2.0
    environment.use_container()
    with _run(services) as process:
        assert process.stdin is not None
        assert process.stdout is not None
        assert process.stdout.readline() == "ready\n"
        aws.mode = "hang"
        time.sleep(1.2)  # the next call starts a load, and does not wait for it
        started = time.monotonic()
        process.stdin.write("\n")
        process.stdin.flush()
        process.stdout.read()
        assert process.wait(30) in (0, 1)  # 1: a machine so slow that the credentials had expired
        assert time.monotonic() - started < 25


FORK = """
import asyncio, os, sys, fanferro

def connect():
    return fanferro.Client(
        region="eu-west-1", endpoint_url=sys.argv[1], provisioning=fanferro.Provisioning.assume(),
        account_id="123456789012",
    )

async def send(client):
    await client.queue("q").send({"n": 1})

async def main():
    client = connect()
    await send(client)
    sys.stdout.write("ready\\n")
    sys.stdout.flush()
    sys.stdin.readline()
    await send(client)  # starts a load that hangs
    return client

client = asyncio.run(main())
pid = os.fork()
if pid == 0:
    del client  # with the load that runs in the parent
    os.environ["AWS_ACCESS_KEY_ID"] = "AKIACHILD"
    os.environ["AWS_SECRET_ACCESS_KEY"] = "child"
    asyncio.run(send(connect()))
    os._exit(0)
print("child", os.waitstatus_to_exitcode(os.waitpid(pid, 0)[1]), flush=True)
"""


@pytest.mark.skipif(not hasattr(os, "fork"), reason="needs fork()")
def test_a_fork_while_a_load_hangs(environment: Environment, aws: FakeAws, services: FakeServices) -> None:
    aws.lifetime = 4.0
    environment.use_container()
    command = [sys.executable, "-W", "ignore::DeprecationWarning", "-c", FORK, services.url]
    with subprocess.Popen(
        command, stdin=subprocess.PIPE, stdout=subprocess.PIPE, encoding="utf-8", cwd=ROOT
    ) as process:
        assert process.stdin is not None
        assert process.stdout is not None
        assert process.stdout.readline() == "ready\n"
        aws.mode = "hang"
        time.sleep(2.2)  # past half of the lifetime
        process.stdin.write("\n")
        process.stdin.flush()
        assert process.stdout.read() == "child 0\n"
    assert process.returncode == 0
