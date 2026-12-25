"""Large payloads (claim checks): store big messages in S3 and send a pointer.

SQS accepts messages of up to 1 MiB, SNS of up to 256 KiB by default. With :class:`LargePayloads`,
messages whose encoded size exceeds ``threshold`` (256 KiB by default), or the destination's size
limit when that is lower, are uploaded to S3 and replaced by a small pointer; consumers download
them transparently (the handler never notices).

The pointer can contain:

* the bucket and key (``reference="s3"``): receivers need ``s3:GetObject``, and ``s3:ListBucket`` on the bucket, without
  which S3 denies access to an object that no longer exists;
* a presigned URL (``reference="url"``): receivers need no AWS permissions at all;
* both (``reference="both"``): receivers try their preferred method first.

``format="aws_extended"`` writes pointers compatible with the AWS SQS/SNS Extended Client
libraries (Java, Python), so fanferro can interoperate with services that use them. Consumers
accept both formats regardless of this setting.

Lifecycle: payload objects are not deleted by default (with SNS fan-out several subscribers read
the same object). Configure an S3 lifecycle rule on the prefix, or pass
``delete_offloaded_payloads=True`` to consumers of point-to-point queues. Such a consumer acks a
message whose object no longer exists as an already processed duplicate (``message.duplicate``),
because the ack of another copy deleted it: a message whose object expired or was deleted for any
other reason is dropped the same way rather than dead-lettered.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import timedelta
from typing import TYPE_CHECKING, Any, Literal

from fanferro._checks import check_fields
from fanferro._utils import Duration, seconds
from fanferro.errors import ConfigurationError
from fanferro.provisioning import Kms

if TYPE_CHECKING:
    from collections.abc import Mapping, Sequence

__all__ = ["LargePayloads", "PayloadFetch"]

_MAX_BUCKET_NAME = 63
"""Maximum length of S3 bucket names."""
_S3_MAX_PUT_OBJECT_BYTES = 5 * 1024**3
"""The largest object S3 stores with one ``PutObject``: the limit of offloaded payloads."""


@dataclass(frozen=True, slots=True)
class LargePayloads:
    """Offload large message bodies to S3.

    Attributes:
        bucket: Bucket for payload objects, without the client's ``bucket_prefix``.
        prefix: Key prefix; the object key is ``{prefix}{message_id}/{sha256 of the body}``
            (idempotent across retries of the same bytes).
        threshold: Offload when the encoded message (body plus attributes) exceeds this many bytes,
            or the destination's size limit when that is lower.
        always: Offload every message regardless of size.
        max_bytes: Refuse payloads larger than this many bytes with
            :class:`~fanferro.errors.MessageTooLargeError` before anything is uploaded. The default,
            64 MiB, is what consumers download by default (:attr:`PayloadFetch.max_bytes`), so that
            producers do not publish messages that consumers refuse; raise both together. ``None``
            allows up to 5 GiB, the most S3 stores with one upload.
        reference: What the pointer contains: ``"s3"``, ``"url"`` (presigned) or ``"both"``.
        presign_ttl: Lifetime of presigned URLs (24 hours by default, at most 7 days). A URL signed
            with temporary credentials (an IAM role) stops working when they expire, which can be
            sooner: consumers that can read the bucket should get ``reference="both"``.
        format: ``"fanferro"`` or ``"aws_extended"`` (AWS extended client compatible; S3 only).
        encryption: ``"s3"`` (SSE-S3), a :class:`fanferro.Kms` key (SSE-KMS) or ``None`` (bucket default).
        bucket_key: Use S3 bucket keys with SSE-KMS (fewer KMS requests).
        storage_class: S3 storage class, e.g. ``"INTELLIGENT_TIERING"``.
        create_bucket: Create the bucket during provisioning if it does not exist.
        prefixed: Prepend the client's ``bucket_prefix`` to ``bucket`` (``False`` for a bucket
            shared by several environments).
        bucket_owner: Account id (12 digits) that must own the bucket; ``None`` (the default) means
            the client's own account, resolved once through STS (or the client's ``account_id``).
            Every S3 call for a payload sends it as ``ExpectedBucketOwner``, so S3 refuses a bucket
            of any other account: bucket names are global, and a payload bucket that was deleted
            or never created could be registered by someone else, who would then receive the
            bodies. Set it for a bucket that another account of yours owns.
    """

    bucket: str
    prefix: str = "fanferro/"
    threshold: int = 256 * 1024
    always: bool = False
    max_bytes: int | None = 64 * 1024 * 1024
    reference: Literal["s3", "url", "both"] = "s3"
    presign_ttl: Duration = timedelta(hours=24)
    format: Literal["fanferro", "aws_extended"] = "fanferro"
    encryption: Literal["s3"] | Kms | None = None
    bucket_key: bool = True
    storage_class: str | None = None
    create_bucket: bool = False
    prefixed: bool = True
    bucket_owner: str | None = None

    def __post_init__(self) -> None:
        check_fields(self)
        if not self.bucket:
            raise ConfigurationError("bucket must not be empty")
        if self.bucket_owner is not None:
            _check_account_id(self.bucket_owner, "bucket_owner")
        if self.threshold <= 0:
            raise ConfigurationError("threshold must be positive")
        if self.max_bytes is not None and not 0 < self.max_bytes <= _S3_MAX_PUT_OBJECT_BYTES:
            raise ConfigurationError(
                f"max_bytes must be positive and at most {_S3_MAX_PUT_OBJECT_BYTES} (5 GiB, the most S3 stores "
                f"with one upload), got {self.max_bytes}; None allows up to that"
            )
        if self.format == "aws_extended" and self.reference != "s3":
            raise ConfigurationError("the aws_extended pointer format only supports reference='s3'")

    def bucket_name(self, bucket_prefix: str = "") -> str:
        """The AWS name of the bucket: ``bucket_prefix + bucket``, unless ``prefixed`` is ``False``.

        Raises:
            ConfigurationError: The prefixed name is longer than the 63 characters S3 allows.
        """
        if not self.prefixed or not bucket_prefix:
            return self.bucket
        name = bucket_prefix + self.bucket
        if len(name) > _MAX_BUCKET_NAME:
            raise ConfigurationError(
                f"bucket name {name!r} (prefix {bucket_prefix!r} + {self.bucket!r}) is {len(name)} characters; "
                f"S3 allows {_MAX_BUCKET_NAME} - shorten the prefix or the bucket"
            )
        return name

    def to_core(self, bucket_prefix: str = "") -> dict[str, Any]:
        """The core representation, with the client's ``bucket_prefix`` applied."""
        encryption: dict[str, Any]
        if self.encryption is None:
            encryption = {"mode": "bucket_default"}
        elif isinstance(self.encryption, Kms):
            encryption = {"mode": "kms", "key_id": self.encryption.key_id, "bucket_key": self.bucket_key}
        else:
            encryption = {"mode": "s3"}
        return {
            "bucket": self.bucket_name(bucket_prefix),
            "key_prefix": self.prefix,
            "threshold": self.threshold,
            "always": self.always,
            "max_bytes": self.max_bytes,
            "reference": self.reference,
            "presign_ttl": seconds(self.presign_ttl, "presign_ttl"),
            "format": self.format,
            "encryption": encryption,
            "storage_class": self.storage_class,
            "bucket_owner": self.bucket_owner,
        }


@dataclass(frozen=True, slots=True)
class PayloadFetch:
    """How consumers download offloaded payloads.

    Attributes:
        max_bytes: Refuse payloads larger than this (protects memory). Producers refuse to offload
            larger ones by default (:attr:`LargePayloads.max_bytes`): raise both together.
        prefer: Try ``"s3"`` (``GetObject``) or ``"url"`` (presigned URL) first.
        allowed_url_hosts: Hosts presigned URLs may point to (``*.example.com`` wildcards allowed, any
            port). Empty means the endpoints of S3 (path-style and virtual-hosted-style, regional,
            dual-stack, FIPS, Transfer Acceleration, access points and S3 Express, of the commercial
            and China partitions and of the client's own partition, such as ``amazonaws.eu``), not
            other hosts under AWS's domains such as load balancers or EC2 instances. URLs on the
            ``endpoint_url`` (same scheme, host and port) are allowed either way. This blocks
            server-side request forgery through crafted messages; redirects are not followed, and a
            pointer whose payload is fetched by URL must record its SHA-256 (fanferro always does).
        allow_http: Allow plain ``http://`` URLs (always allowed for an ``http://`` ``endpoint_url``).
        allowed_buckets: Buckets (their names in S3, with any ``bucket_prefix``) that pointers with
            a bucket and key may name: consumers read payloads only from these, and
            ``delete_offloaded_payloads`` deletes objects only in these (a pointer whose payload
            came from its URL names a bucket and key that were not read). ``["*"]`` allows any
            bucket the credentials allow. Empty (the default) means the buckets the client
            offloads payloads to itself: the bucket of its ``large_payloads`` and those of its
            topics and queues. A pointer is part of the message, so whoever can send to the queue
            chooses the bucket and key; list the buckets of other services that offload payloads
            to your queues here.
        bucket_owners: The accounts (12-digit ids) that own buckets of other accounts in
            ``allowed_buckets``, by bucket name. Consumers send the owner of a bucket as
            ``ExpectedBucketOwner`` when they read or delete payloads, so S3 refuses a bucket that
            someone else registered under that name: any bucket not listed here must belong to the
            client's own account (or to the ``bucket_owner`` of the :class:`LargePayloads` that
            uses it).
        verify_checksum: Verify the recorded size and SHA-256.
    """

    max_bytes: int = 64 * 1024 * 1024
    prefer: Literal["s3", "url"] = "s3"
    allowed_url_hosts: Sequence[str] = field(default_factory=tuple)
    allow_http: bool = False
    allowed_buckets: Sequence[str] = field(default_factory=tuple)
    bucket_owners: Mapping[str, str] = field(default_factory=dict)
    verify_checksum: bool = True

    def __post_init__(self) -> None:
        check_fields(self)
        for name in ("allowed_url_hosts", "allowed_buckets"):
            if isinstance(getattr(self, name), str):
                raise TypeError(f"{name} must be a list of names, not a string")
        for bucket, owner in self.bucket_owners.items():
            _check_account_id(owner, f"bucket_owners[{bucket!r}]")

    def to_core(self) -> dict[str, Any]:
        """The core representation."""
        return {
            "max_bytes": self.max_bytes,
            "prefer": self.prefer,
            "allowed_url_hosts": list(self.allowed_url_hosts),
            "allow_http": self.allow_http,
            "allowed_buckets": list(self.allowed_buckets),
            "bucket_owners": dict(self.bucket_owners),
            "verify_checksum": self.verify_checksum,
        }


def _check_account_id(value: str, name: str) -> None:
    """Rejects an account id that is not 12 digits (S3 would answer ``InvalidBucketOwnerAWSAccountID``)."""
    if len(value) != 12 or not value.isascii() or not value.isdigit():
        raise ConfigurationError(f"{name} must be a 12-digit AWS account id, got {value!r}")
