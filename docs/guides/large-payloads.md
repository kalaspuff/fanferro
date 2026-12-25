# Large payloads (claim checks)

```python
client = fanferro.Client(
    large_payloads=fanferro.LargePayloads(
        bucket="my-app-payloads",
        prefix="events/",
        threshold=256 * 1024,         # offload when body + attributes exceed this
        reference="both",             # "s3", "url" (presigned) or "both"
        presign_ttl=timedelta(days=2),  # default: 24 hours
        encryption=fanferro.Kms("alias/my-key"),   # or "s3", or None (bucket default)
    )
)
```

Publishing a message whose encoded size exceeds the threshold (or the destination's size limit, when
that is lower: 256 KiB for SNS topics by default, a queue's `max_message_size`) uploads the body to
`s3://bucket/{prefix}{message_id}/{sha256 of the body}` and sends a small pointer instead. The upload
carries the same SHA-256 as its checksum (`x-amz-checksum-sha256`), which S3 checks and stores with
the object, and is signed with it, so the body is hashed once. Consumers
resolve pointers before your handler runs; handlers never notice. Per destination:
`client.topic("x", large_payloads=LargePayloads(...))` or `large_payloads=None` to disable.
`create_bucket=True` creates the bucket when the client provisions (`async with client` or
`client.provision()`), the client's and those of topics and queues, each once; otherwise the
bucket must exist (publishing fails with `NoSuchBucket`). `fanferro.testing.memory_client()` creates
them without `create_bucket` too, when it provisions, unless its provisioning policy creates nothing.
`Client(bucket_prefix="staging-")` prepends an environment prefix to every bucket name (opt one
out with `prefixed=False`); see
[Deployment → Several environments in one AWS account](deployment.md#several-environments-in-one-aws-account). The
pointer takes one of the 100 message attributes, so an offloaded message can carry at most 99: a
message with more fails before anything is uploaded.

Payloads larger than `max_bytes` (64 MiB by default) fail with `MessageTooLargeError` before
anything is uploaded too: consumers refuse payloads over their `PayloadFetch.max_bytes`, also 64 MiB
by default, so a larger message would only be dead-lettered as undecodable. Raise both together to
send larger payloads; `max_bytes=None` allows up to 5 GiB, the most S3 stores with one upload.

## Bucket + key or presigned URL

* `reference="s3"`: consumers need `s3:GetObject` (and KMS decrypt for SSE-KMS), and `s3:ListBucket` on the bucket:
  without it S3 answers `AccessDenied` for an object that is gone, too, and nothing tells which of the two it is.
* `reference="url"`: consumers download with plain HTTPS - useful for other teams/accounts that
  should not get S3 permissions. The URL can do what the publisher that signed it may do, which therefore needs
  `s3:GetObject` and `s3:ListBucket` (and `kms:Decrypt` for SSE-KMS) besides `s3:PutObject`. Presigned URLs expire after `presign_ttl` (24 hours by default,
  at most 7 days, the limit of AWS signatures). A message that waits longer (a consumer outage, a
  redrive from the dead-letter queue) can no longer be fetched: it fails to decode ("payload URL
  expired at ...") and is dead-lettered by default. A URL signed with temporary credentials (an
  IAM role on EC2, ECS, EKS or Lambda) also stops working when those credentials expire, often
  within hours: choose `presign_ttl` for how long messages may wait, and `reference="both"` when
  consumers can read the bucket. URLs are signed with the time of S3's last answer where the publisher's
  clock is a minute off or more.
* `reference="both"`: consumers try the method `PayloadFetch(prefer=...)` names first (`"s3"` by
  default, else `"url"`) and fall back to the other.

A download by URL is tried up to five times. An attempt fails when connecting takes 3.1 seconds or nothing arrives for
10 (`Timeouts` and `AwsRetry` are for the calls of the AWS SDK). While no data arrives, the last one begins at most 15
seconds after the first, so a host that is out of reach costs about 20 seconds; a payload that arrives slowly may take
5 minutes in all.

## Safety

Whoever can send to a consumed queue, or publish to a subscribed topic, can write a pointer of
their own. `PayloadFetch` (client option `payload_fetch=`) limits what consumers download:

* `max_bytes` (64 MiB, like `LargePayloads.max_bytes`, which keeps producers from offloading more).
* `allowed_url_hosts`: the hosts presigned URLs may point to (`*.example.com` wildcards, any port).
  By default the endpoints of S3 only: `s3.<region>.amazonaws.com` and `<bucket>.s3...`,
  the legacy `s3-<region>` and `s3.amazonaws.com` names, dual-stack, FIPS, Transfer Acceleration,
  access points, Multi-Region Access Points and S3 Express, in the commercial and China partitions
  and the client's own (`amazonaws.eu`, ...). Other hosts under AWS's domains are refused: load
  balancers, EC2 instances and VPC endpoints often resolve to private addresses, so a crafted
  pointer could otherwise make consumers request internal services (server-side request forgery).
  List hosts here to fetch from elsewhere (a VPC endpoint, a CDN); the list replaces the S3
  endpoints. URLs on your `endpoint_url` (same scheme, host and port: an emulator) are allowed
  either way.
* `allow_http`: plain `http://` URLs (an `http://` `endpoint_url` needs no such permission).
* `allowed_buckets`: the buckets (their names in S3, with any `bucket_prefix`) that pointers with a
  bucket and key may name, to read payloads from and, with `delete_offloaded_payloads=True`, to
  delete them from; `["*"]` allows any bucket the consumer's credentials allow. By default, the
  buckets the client offloads payloads to itself: the bucket of its `large_payloads` and those of
  its topics and queues. A consumer of messages that other services offload, without
  `large_payloads` of its own or with another bucket, lists their buckets here. A pointer is part
  of the message, so whoever can send to the queue chooses the bucket and key it names: without
  the list, a crafted pointer could have a consumer read (or delete) any object its credentials
  reach. Messages whose pointer names another bucket fail to decode (`message.decode_failed`) and
  are dead-lettered. A pointer can carry a URL as well as a bucket and key that were never read,
  so deletes are checked on their own: the consumer refuses to delete in another bucket and emits
  `consumer.error`. Grant consumers `s3:GetObject`, `s3:ListBucket` (and `s3:DeleteObject`) on the payload
  buckets only, too.
* `bucket_owners`: the accounts that own buckets of other accounts in `allowed_buckets`, by bucket
  name (see [Bucket owners](#bucket-owners)).
* `verify_checksum`: the size and SHA-256 recorded in the pointer are checked (on by default). With
  this off, or for a pointer without a SHA-256, a payload read by bucket and key is compared with the
  checksum S3 stores with it, if any; one fetched by URL is not checked beyond its size.

A pointer whose payload is fetched by URL must record its SHA-256, which fanferro writes in every
pointer with a URL: a crafted one without it fails to decode, so that whatever a host answers cannot become a
message body. Redirects are not followed: a URL that answers with one fails to decode, so a pointer
cannot lead a consumer to a host outside the list.

## Bucket owners

Bucket names are global: a payload bucket that was deleted, or never created because provisioning
was skipped, can be created by any other AWS account under the same name. Publishers would then
upload message bodies, which may hold personal data, to a bucket that account controls. So every S3
call fanferro makes for a payload (`PutObject`, `GetObject`, `DeleteObject`, and `HeadBucket` while
provisioning) names the account that must own the bucket, as S3's `ExpectedBucketOwner`, and S3
answers `AccessDenied` for a bucket of any other account:

* By default the owner is the client's own account: the `account_id` given to the client, or the
  one STS reports for its credentials (`GetCallerIdentity`, asked once, which needs no permission).
* `LargePayloads(bucket_owner="111122223333")` names another account, for a bucket that another
  account of yours owns (a central payload account). Publishers then need a bucket policy that lets
  them write to it, and consumers read it with that owner, as the client's own buckets.
* `PayloadFetch(bucket_owners={"their-payloads": "111122223333"})` names the owners of other
  accounts' buckets that consumers read (`allowed_buckets`): any bucket not listed there must
  belong to the client's account (or to the `bucket_owner` of a `LargePayloads` that uses it),
  `["*"]` included.

```python
client = fanferro.Client(
    large_payloads=fanferro.LargePayloads("my-app-payloads"),  # owned by this account
    payload_fetch=fanferro.PayloadFetch(
        allowed_buckets=["my-app-payloads", "billing-payloads"],
        bucket_owners={"billing-payloads": "111122223333"},  # the billing team's account
    ),
)
```

Publishing to a bucket of another account fails with `AccessDeniedError` (the error names the owner
fanferro expected), a message whose payload a consumer may not read goes back to its queue for about an hour
(`payload.unavailable`, [more](failure-handling.md#when-s3-or-sns-cannot-be-reached)), and provisioning
reports the bucket as failed rather than as existing. Make sure an account is yours before you name
it: the error looks the same for a bucket that someone else registered under your bucket's name.
Provisioning with `create_bucket=True` creates missing buckets only for the client's own account.
S3 answers `AccessDenied` for missing permissions too: `HeadBucket` needs `s3:ListBucket` (with
`s3:GetBucketLocation` as a fallback), which provisioning needs to confirm the owner of a bucket.

## Interoperability

`format="aws_extended"` writes pointers in the format of the AWS SQS/SNS Extended Client
Libraries (`ExtendedPayloadSize` attribute, `PayloadS3Pointer` body), so Java/Python services
using them can read fanferro messages. fanferro reads both formats regardless, and the legacy
pointers of those libraries too (`SQSLargePayloadSize` attribute, `MessageS3Pointer` body: the Java
library before 2.0, the Python ones with `use_legacy_attribute=True`).

## Cleanup

Objects are kept by default because SNS fan-out delivers the same pointer to several queues. Use
an S3 lifecycle rule on the prefix (fanferro creates none, even with `create_bucket=True`), or `client.consumer(queue, delete_offloaded_payloads=True)` on
point-to-point queues. That deletes on ack only, so keep such a rule for the objects of discarded and dead-lettered messages, and it
does nothing with `reference="url"`, whose pointers do not name the object. The key is derived from the message id and the body, so publish retries
of the same bytes overwrite the same object instead of creating new ones, while a message published
again with the same id but another body (CloudEvents stamp a new time) gets its own object rather
than replacing the one an earlier copy points to.

With `delete_offloaded_payloads=True`, every copy of a message (a duplicate delivery of a standard
queue, a publish retry of the same bytes) points to the same object, which the ack of the first
copy deletes. A consumer with this option therefore treats a payload object that no longer exists
(S3 answers `NoSuchKey`) as the sign of a message that was already processed: it acks the message
without running a handler and emits `message.duplicate` (with `reason="payload_deleted"`), as
`IdempotencyMiddleware` does for a completed message. Nothing tells it whether the message was processed, so it warns, too:
`payload.missing` names the object, whose key holds the message's id.

Take into account before enabling it:

* A message whose object is missing for any other reason is dropped the same way, not
  dead-lettered: an S3 lifecycle rule that expired the object before the message was consumed, a
  manual or scripted delete, a consumer of another queue (SNS fan-out) that deleted the shared
  object. Keep a lifecycle rule's expiry well above the longest time a message can wait in the
  queue (its retention period, and the time it spends in redrive from a dead-letter queue), and
  enable the option only on point-to-point queues. Alarm on `payload.missing`: duplicates are few, so more than one
  now and then means that messages are lost. Leave the option off where that must not happen: a missing object is then a
  decode failure, and the message is dead-lettered.
* A missing bucket (`NoSuchBucket`), denied access and other errors are not affected: the message fails to
  decode (`on_decode_error`), or [goes back to its queue](failure-handling.md#when-s3-or-sns-cannot-be-reached).
