"""Command line helpers: ``fanferro guide | version | events | attributes | dlq``."""

from __future__ import annotations

import argparse
import asyncio
import base64
import io
import json
import sys
from importlib import resources
from pathlib import Path
from typing import TYPE_CHECKING, Any

from fanferro import __version__
from fanferro._core import event_kinds, reserved_attributes
from fanferro._utils import printable

if TYPE_CHECKING:
    from fanferro._core import AttributeValue
    from fanferro.client import Client
    from fanferro.redrive import DeleteMessagesResult, PeekedMessage, RedriveFailure, RedriveResult
    from fanferro.resources import Queue

_PREVIEW = 200


def _guide() -> str:
    return resources.files("fanferro").joinpath("AGENT_GUIDE.md").read_text(encoding="utf-8")


def _printed(guide: str) -> str:
    """The text with links to pages that are not installed as URLs; ``patterns.md`` is ``fanferro guide patterns``."""
    pages = f"https://github.com/kalaspuff/fanferro/blob/v{__version__}/"
    return guide.replace("](../../", f"]({pages}").replace("](../", f"]({pages}docs/")


def _guides() -> dict[str, Path]:
    """The guides on single topics by name: files of the wheel, or of docs/guides in a checkout."""
    package = Path(__file__).resolve().parent
    checkout = package.parents[1]
    in_checkout = (checkout / "crates" / "fanferro-py").is_dir()
    directory = checkout / "docs" / "guides" if in_checkout else package / "guides"
    return {path.stem: path for path in sorted(directory.glob("*.md"))}


def _add_dlq_commands(commands: Any) -> None:
    dlq = commands.add_parser(
        "dlq",
        help="inspect, redrive or clean up a dead-letter queue",
        description="Inspect a dead-letter queue, move its messages back to the queues they came from, or "
        "delete messages of some types.",
    )
    actions = dlq.add_subparsers(dest="action", required=True)
    connection = argparse.ArgumentParser(add_help=False)
    connection.add_argument("--queue-url", required=True, help="URL of the dead-letter queue")
    connection.add_argument("--region", help="AWS region (default: from the environment)")
    connection.add_argument("--endpoint-url", help="endpoint of an AWS-compatible service (e.g. an emulator)")
    connection.add_argument("--profile", help="AWS profile")
    connection.add_argument("--json", action="store_true", help="print JSON")
    filters = argparse.ArgumentParser(add_help=False)
    filters.add_argument(
        "--type",
        action="append",
        dest="types",
        metavar="TYPE",
        help="only messages of this type, matched exactly (repeat it for several types)",
    )
    filters.add_argument("--reason", help='only messages dead-lettered for this reason, e.g. "retries exhausted"')
    actions.add_parser(
        "stats", parents=[connection], help="approximate numbers of visible, in-flight and delayed messages"
    )
    peek = actions.add_parser(
        "peek",
        parents=[connection],
        help="show messages with why they were dead-lettered (they stay in the queue)",
        description="Show messages with why they were dead-lettered. They are received and made visible again: "
        "each peek counts as a receive of the messages.",
    )
    peek.add_argument("--limit", type=int, default=10, help="most messages to show (default: 10)")
    redrive = actions.add_parser(
        "redrive",
        parents=[connection, filters],
        help="move messages back to the queue they came from (or to --to-url)",
        description="Move messages back to the queue they were dead-lettered from (or to --to-url), without "
        "fanferro's dead-letter metadata and, unless --keep-attempts, with a fresh retry budget. With --type or "
        "--reason, only the messages they match: the others stay, hidden until the redrive ends.",
    )
    redrive.add_argument("--to-url", help="move every message to this queue instead of its source")
    redrive.add_argument("--limit", type=int, help="most messages to move (default: all)")
    redrive.add_argument("--max-per-second", type=float, help="most messages to move per second (default: no limit)")
    redrive.add_argument(
        "--keep-attempts",
        action="store_true",
        help="keep fanferro.attempt (requeue retries) so the moved messages do not get a fresh retry budget",
    )
    delete = actions.add_parser(
        "delete",
        parents=[connection, filters],
        help="delete the messages of some types (shows what it would delete without --yes)",
        description="Delete the messages that --type and --reason match (at least one is needed; with both, a "
        "message must match both). Without --yes it deletes nothing and shows how many messages match, by type. "
        "The others stay, hidden until it ends.",
    )
    delete.add_argument("--limit", type=int, help="most messages to delete (default: all that match)")
    delete.add_argument("--yes", action="store_true", help="delete them (they cannot be recovered)")


def _client(args: argparse.Namespace) -> Client:
    """The client the ``dlq`` commands use (replaced in tests)."""
    from fanferro.client import Client

    return Client(region=args.region, endpoint_url=args.endpoint_url, profile=args.profile)


def _attribute_json(value: AttributeValue) -> Any:
    raw = value.value
    if isinstance(raw, bytes):
        return {"type": value.data_type, "base64": base64.b64encode(raw).decode()}
    return {"type": value.data_type, "value": raw}


def _peeked_json(message: PeekedMessage) -> dict[str, Any]:
    return {
        "sqs_message_id": message.sqs_message_id,
        "sent_at": message.sent_at.isoformat() if message.sent_at else None,
        "receive_count": message.receive_count,
        "group_id": message.group_id,
        "source": message.source,
        "dead_letter_info": dict(message.dead_letter_info.document) if message.dead_letter_info else None,
        "attributes": {name: _attribute_json(value) for name, value in message.raw_attributes.items()},
        "body": message.body,
    }


def _print_peeked(message: PeekedMessage) -> None:
    # Everything but the counts is the sender's to write (the body, fanferro.dead-letter): escaped,
    # so that escape sequences cannot retitle, clear or recolour the terminal, or forge lines.
    info = message.dead_letter_info
    print(printable(message.sqs_message_id))
    sent = message.sent_at.isoformat() if message.sent_at else "?"
    print(f"  sent at:       {sent} (received {message.receive_count} times)")
    if message.group_id:
        print(f"  group:         {printable(message.group_id)}")
    print(f"  source:        {printable(message.source or '(unknown)')}")
    if info is not None:
        print(f"  reason:        {printable(info.reason)}")
        if info.error_type:
            error = f"{info.error_type}: {info.error_message or ''}"
            print(f"  error:         {printable(error)}")
    else:
        print("  reason:        (not dead-lettered by fanferro)")
    if message.requeued_attempts:
        print(f"  requeued:      {message.requeued_attempts} attempts")
    preview = message.body if len(message.body) <= _PREVIEW else message.body[:_PREVIEW] + "..."
    print(f"  body:          {printable(preview)}")


def _failure_json(failure: RedriveFailure) -> dict[str, Any]:
    return {
        "sqs_message_id": failure.sqs_message_id,
        "destination": failure.destination,
        "error_type": type(failure.error).__name__,
        "error": str(failure.error),
    }


def _print_left(result: RedriveResult | DeleteMessagesResult, *, stopped: bool) -> None:
    from fanferro.redrive import DeleteMessagesResult

    if result.skipped:
        print(f"skipped {result.skipped} message(s) that did not match (still in the queue)")
    if result.unreached != 0:
        count = "an unknown number of" if result.unreached is None else f"about {result.unreached}"
        # The error that stopped it says why.
        why = "" if stopped else " (behind others of their FIFO message group, or too many messages are in flight)"
        if result.unreached is None and not stopped:
            why = " (the queue's counts were out of date, or the answer to a receive was lost): run it again in a while"
        print(f"did not reach {count} message(s){why}")
        behind = result.unreached is not None  # else nothing says that they are behind others
        if behind and isinstance(result, DeleteMessagesResult) and result.dry_run and result.matched and not stopped:
            print("  deleting the messages in front of them may bring up more to delete")
    if result.unreleased:
        print(f"could not make {result.unreleased} message(s) visible again: they reappear within minutes")


def _failure_line(failure: RedriveFailure) -> str:
    return f"{failure.sqs_message_id}: {type(failure.error).__name__}: {failure.error}"


async def _delete(queue: Queue, args: argparse.Namespace) -> int:
    from fanferro.errors import DeleteMessagesError

    stopped: DeleteMessagesError | None = None
    try:
        result = await queue.delete_messages(
            types=args.types, reason=args.reason, limit=args.limit, dry_run=not args.yes
        )
    except DeleteMessagesError as error:
        stopped, result = error, error.result
    if args.json:
        document = {
            "dry_run": result.dry_run,
            "deleted": result.deleted,
            "matched": result.matched,
            "skipped": result.skipped,
            "unreached": result.unreached,
            "unreleased": result.unreleased,
            "not_deleted": [_failure_json(failure) for failure in result.not_deleted],
        }
        print(json.dumps(document, indent=2))
    else:
        total = sum(result.matched.values())
        print(f"would delete {total} message(s)" if result.dry_run else f"deleted {result.deleted} message(s)")
        for name, count in result.matched.items():
            print(f"  {count:>6} of type {printable(name)}" if name else f"  {count:>6} without a type")
        for failure in result.not_deleted:
            print(printable(f"not deleted: {_failure_line(failure)}"))
        _print_left(result, stopped=stopped is not None)
        if result.dry_run and total:
            print("nothing was deleted: add --yes to delete them")
    if stopped is not None:
        print(printable(f"fanferro: delete stopped: {stopped.__cause__ or stopped}"), file=sys.stderr)
        return 1
    return 0 if result.ok else 1


async def _dlq(args: argparse.Namespace) -> int:
    from fanferro.errors import RedriveError
    from fanferro.provisioning import Provisioning

    client = _client(args)
    try:
        queue = client.queue(url=args.queue_url, provisioning=Provisioning.existing())
        if args.action == "stats":
            counts = (await queue.approximate_count()).as_dict()
            if args.json:
                print(json.dumps(counts))
            else:
                for name, count in counts.items():
                    print(f"{name:<10} {count}")
            return 0
        if args.action == "peek":
            messages = await queue.peek(args.limit)
            if args.json:
                print(json.dumps([_peeked_json(message) for message in messages], indent=2))
            elif not messages:
                print("no visible messages")
            else:
                for message in messages:
                    _print_peeked(message)
            return 0
        if args.action == "delete":
            return await _delete(queue, args)
        target = client.queue(url=args.to_url, provisioning=Provisioning.existing()) if args.to_url else None
        stopped: RedriveError | None = None
        try:
            result = await queue.redrive(
                target,
                types=args.types,
                reason=args.reason,
                limit=args.limit,
                max_per_second=args.max_per_second,
                reset_attempts=not args.keep_attempts,
            )
        except RedriveError as error:
            # What it did until a receive failed or SQS refused: messages it left in both queues among them.
            stopped, result = error, error.result
        if args.json:
            print(
                json.dumps(
                    {
                        "moved": result.moved,
                        "destinations": result.destinations,
                        "skipped": result.skipped,
                        "unreached": result.unreached,
                        "unreleased": result.unreleased,
                        "not_moved": [_failure_json(failure) for failure in result.not_moved],
                        "not_deleted": [_failure_json(failure) for failure in result.not_deleted],
                    },
                    indent=2,
                )
            )
        else:
            print(f"moved {result.moved} message(s)")
            for url, count in result.destinations.items():
                print(f"  {count:>6} to {printable(url)}")
            for failure in result.not_moved:
                print(printable(f"not moved: {_failure_line(failure)}"))
            for failure in result.not_deleted:
                print(printable(f"moved but not deleted (now in both queues): {_failure_line(failure)}"))
            _print_left(result, stopped=stopped is not None)
        if stopped is not None:
            print(printable(f"fanferro: redrive stopped: {stopped.__cause__ or stopped}"), file=sys.stderr)
            return 1
        return 0 if result.ok else 1
    finally:
        await client.close()


def main(argv: list[str] | None = None) -> int:
    """Entry point of the ``fanferro`` command."""
    parser = argparse.ArgumentParser(prog="fanferro", description="fanferro: SNS + SQS messaging for Python.")
    commands = parser.add_subparsers(dest="command")
    guides = _guides()
    guide = commands.add_parser(
        "guide",
        help="print the usage guide (written for developers and AI agents), or the guide on one topic",
        description="Print the usage guide, or with a TOPIC the guide that goes into its details: " + ", ".join(guides),
    )
    guide.add_argument("topic", nargs="?", choices=list(guides), metavar="TOPIC", help="such as patterns or deployment")
    commands.add_parser("version", help="print the installed version")
    commands.add_parser("events", help="list event kinds with their default log levels")
    commands.add_parser("attributes", help="list message attributes fanferro reads or writes")
    _add_dlq_commands(commands)
    args = parser.parse_args(argv)
    if args.command == "guide":
        if isinstance(sys.stdout, io.TextIOWrapper):
            # Into a pipe or a file Windows writes its ANSI code page, which has no arrows or check marks.
            sys.stdout.reconfigure(encoding="utf-8")
        sys.stdout.write(_printed(guides[args.topic].read_text(encoding="utf-8") if args.topic else _guide()))
    elif args.command == "version":
        print(__version__)
    elif args.command == "events":
        for name, level, description in event_kinds():
            print(f"{name:<30} {level:<8} {description}")
    elif args.command == "attributes":
        for name in reserved_attributes():
            print(name)
    elif args.command == "dlq":
        from fanferro.errors import FanferroError

        try:
            return asyncio.run(_dlq(args))
        except FanferroError as error:
            print(f"fanferro: {type(error).__name__}: {error}", file=sys.stderr)
            return 2
    else:
        parser.print_help()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
