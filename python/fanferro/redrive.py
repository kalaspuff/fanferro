"""What :meth:`Queue.peek`, :meth:`Queue.redrive` and :meth:`Queue.delete_messages` return.

* :class:`PeekedMessage` - a message looked at without settling it (typically in a dead-letter
  queue), with why fanferro dead-lettered it.
* :class:`RedriveResult` - what a redrive moved, and the messages it left in the queue
  (:class:`RedriveFailure`).
* :class:`DeleteMessagesResult` - what a filtered delete deleted, or would delete.
"""

from __future__ import annotations

import json
from dataclasses import dataclass, field, fields
from typing import TYPE_CHECKING, Any

from fanferro.messages import _HIDDEN_ATTRIBUTES, _INTERNAL_PREFIX, DeadLetterInfo, requeued_attempts

if TYPE_CHECKING:
    from collections.abc import Mapping
    from datetime import datetime

    from fanferro._core import AttributeValue
    from fanferro.errors import FanferroError

__all__ = ["DeleteMessagesResult", "PeekedMessage", "RedriveFailure", "RedriveResult"]


@dataclass(frozen=True, slots=True)
class PeekedMessage:
    """A message as :meth:`Queue.peek <fanferro.Queue.peek>` saw it (it stays in the queue).

    The body is the SQS body as received: the encoded message in its envelope, an SNS notification
    when the queue is subscribed without raw delivery, or the claim-check pointer of an offloaded
    payload (which is not fetched).
    """

    sqs_message_id: str
    """The SQS message id (of this copy: a dead-lettered copy has its own)."""
    body: str
    """The SQS body as received."""
    raw_attributes: dict[str, AttributeValue]
    """All message attributes, including fanferro's own (``fanferro.dead-letter``, ``fanferro.attempt``...)."""
    receive_count: int
    """``ApproximateReceiveCount`` (the peek's own receive included)."""
    sent_at: datetime | None
    """When SQS accepted this copy."""
    first_received_at: datetime | None
    """When this copy was first received."""
    group_id: str | None
    """FIFO message group id."""
    deduplication_id: str | None
    """FIFO deduplication id."""
    sequence_number: str | None
    """FIFO sequence number."""
    trace_header: str | None
    """The AWS X-Ray trace header (``AWSTraceHeader``), if any."""
    dead_letter_source_arn: str | None
    """The queue SQS's redrive policy moved the message from (``DeadLetterQueueSourceArn``)."""
    source: str | None
    """The queue a redrive moves the message back to: :attr:`dead_letter_source_arn`, else the
    ``source`` fanferro recorded when it dead-lettered the message (an ARN, or a URL when it did not
    know the ARN); ``None`` when neither is known. A redrive uses a recorded ``source`` only when
    that queue's ``RedrivePolicy`` names this dead-letter queue: whoever sends a message can set
    its ``fanferro.dead-letter`` attribute."""

    def __repr__(self) -> str:
        # The body and the attribute values are the message's data (personal data, maybe).
        details = ", ".join(
            f"{field.name}={getattr(self, field.name)!r}"
            for field in fields(self)
            if field.name not in ("sqs_message_id", "body", "raw_attributes")
        )
        return (
            f"PeekedMessage(sqs_message_id={self.sqs_message_id!r}, body=<{len(self.body)} characters>, "
            f"raw_attributes={list(self.raw_attributes)!r}, {details})"
        )

    @classmethod
    def from_core(cls, data: Mapping[str, Any]) -> PeekedMessage:
        """Converts the core representation."""
        return cls(**data)

    @property
    def attributes(self) -> dict[str, AttributeValue]:
        """Message attributes without fanferro's internal ones."""
        return {
            name: value
            for name, value in self.raw_attributes.items()
            if not name.startswith(_INTERNAL_PREFIX) and name not in _HIDDEN_ATTRIBUTES
        }

    @property
    def dead_letter_info(self) -> DeadLetterInfo | None:
        """Why fanferro dead-lettered the message (``None`` when SQS's redrive policy moved it)."""
        value = self.raw_attributes.get("fanferro.dead-letter")
        return None if value is None else DeadLetterInfo.from_json(str(value.value))

    @property
    def requeued_attempts(self) -> int:
        """The attempts ``RetryPolicy(strategy="requeue")`` recorded in ``fanferro.attempt``.

        0 when the message was never requeued. A redrive removes the count unless told otherwise.
        """
        return requeued_attempts(self.raw_attributes)

    def json(self) -> Any:
        """The body parsed as JSON (raises ``ValueError`` when it is not JSON)."""
        return json.loads(self.body)


@dataclass(frozen=True, slots=True)
class RedriveFailure:
    """A message a redrive could not move or delete, or :meth:`Queue.delete_messages` could not delete."""

    sqs_message_id: str
    """The SQS message id in the dead-letter queue."""
    destination: str | None
    """The queue URL it was to be moved to (``None`` when that is not known, or it was to be deleted)."""
    error: FanferroError
    """Why: a :class:`~fanferro.ValidationError` when no source is known (or its ``visibility_timeout`` ran out),
    :class:`~fanferro.ResourceNotFoundError` when the source queue does not exist, or the AWS error."""

    @classmethod
    def from_core(cls, data: Mapping[str, Any]) -> RedriveFailure:
        """Converts the core representation."""
        return cls(sqs_message_id=data["sqs_message_id"], destination=data["destination"], error=data["error"])


@dataclass(frozen=True, slots=True)
class RedriveResult:
    """What :meth:`Queue.redrive <fanferro.Queue.redrive>` did."""

    moved: int
    """How many messages were moved."""
    destinations: dict[str, int] = field(default_factory=dict)
    """How many messages were moved to each queue URL."""
    not_moved: list[RedriveFailure] = field(default_factory=list)
    """Messages left in the dead-letter queue (visible again), and why: they could not be moved, or
    were moved (and are counted in :attr:`moved`) and came back because they failed again. One that could
    not be kept hidden until its turn came is listed too: another redrive may have moved it meanwhile."""
    not_deleted: list[RedriveFailure] = field(default_factory=list)
    """Messages that were moved but could not be deleted from the dead-letter queue: they are in
    both queues now (and counted in :attr:`moved`)."""
    skipped: int = 0
    """How many messages ``types`` and ``reason`` did not match. They stay in the queue as they were,
    visible again; only their receive count went up."""
    unreached: int | None = 0
    """About how many messages of a FIFO queue were not looked at: SQS hands out no further messages
    of a group while an earlier one stays in the queue or is in flight, and none at all while too many
    messages are in flight. Whether they match is not known. ``None`` when that is not known.
    An estimate by SQS's approximate counts, which lag for up to about a minute: messages the run has
    just moved, deleted or received may be in it. Run again to be sure.
    On a standard queue 0, unless the redrive stopped because the queue has as many messages in flight as
    SQS allows (a :class:`~fanferro.RedriveError`). On either, ``None`` instead of 0 when the network may have lost
    the answer to a receive shortly before the end: SQS may have taken messages for it, up to ten, which come back
    after ``visibility_timeout``. Run again then."""
    unreleased: int = 0
    """How many of the messages that stay may still be hidden, because making them visible again failed
    (``sqs:ChangeMessageVisibility`` denied, say). They come back when their visibility timeout runs out."""

    @classmethod
    def from_core(cls, data: Mapping[str, Any]) -> RedriveResult:
        """Converts the core representation."""
        return cls(
            moved=data["moved"],
            destinations=dict(data["destinations"]),
            not_moved=[RedriveFailure.from_core(entry) for entry in data["not_moved"]],
            not_deleted=[RedriveFailure.from_core(entry) for entry in data["not_deleted"]],
            skipped=data["skipped"],
            unreached=data["unreached"],
            unreleased=data["unreleased"],
        )

    @property
    def ok(self) -> bool:
        """Whether every message to move was moved and deleted, and none was out of reach.

        Skipped messages are no failure, unless they could not be made visible again.
        """
        return not self.not_moved and not self.not_deleted and self.unreached == 0 and self.unreleased == 0


@dataclass(frozen=True, slots=True)
class DeleteMessagesResult:
    """What :meth:`Queue.delete_messages <fanferro.Queue.delete_messages>` did, or would do."""

    deleted: int
    """How many messages were deleted (0 in a dry run)."""
    matched: dict[str, int] = field(default_factory=dict)
    """How many messages matched, by message type (``""`` for messages without one): those deleted and
    those in :attr:`not_deleted`, or, in a dry run, those that would be deleted. A dry run on a FIFO
    queue sees the front of each message group only: deleting it brings up the messages counted in
    :attr:`unreached`, which a real run deletes too if they match, unless they are behind a message that does not
    match or one in flight elsewhere."""
    skipped: int = 0
    """How many messages did not match. They stay in the queue as they were, visible again; only
    their receive count went up."""
    not_deleted: list[RedriveFailure] = field(default_factory=list)
    """Messages that matched but could not be deleted (visible again), and why."""
    unreached: int | None = 0
    """About how many messages were not looked at, on a FIFO queue above all (see
    :attr:`RedriveResult.unreached`). In a dry run, matching messages stay too."""
    unreleased: int = 0
    """How many of the messages that stay may still be hidden, because making them visible again failed
    (``sqs:ChangeMessageVisibility`` denied, say). They come back when their visibility timeout runs out."""
    dry_run: bool = False
    """Whether nothing was deleted because ``dry_run=True`` was given."""

    @classmethod
    def from_core(cls, data: Mapping[str, Any], *, dry_run: bool) -> DeleteMessagesResult:
        """Converts the core representation."""
        return cls(
            deleted=data["deleted"],
            matched=dict(data["matched"]),
            skipped=data["skipped"],
            not_deleted=[RedriveFailure.from_core(entry) for entry in data["not_deleted"]],
            unreached=data["unreached"],
            unreleased=data["unreleased"],
            dry_run=dry_run,
        )

    @property
    def ok(self) -> bool:
        """Whether every message that matched was deleted (dry run aside), and none was out of reach.

        Skipped messages are no failure, unless they could not be made visible again.
        """
        return not self.not_deleted and self.unreached == 0 and self.unreleased == 0
