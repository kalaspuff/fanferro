# Security policy

## Reporting a vulnerability

Please report vulnerabilities privately through GitHub security advisories ("Report a vulnerability"
on the repository) or by email to hello@carloscar.com.

## Supported versions

During 0.x only the latest minor release receives fixes.

## Security-relevant behaviour

* **Payload URLs**: claim-check pointers may contain presigned URLs. Consumers only fetch URLs on an
  allow-list (S3 endpoints by default, not other hosts under AWS's domains such as load balancers or
  EC2 instances; `PayloadFetch.allowed_url_hosts`) over HTTPS, or on the configured `endpoint_url`
  (its scheme, host and port), with a size cap and without following redirects, and only for
  pointers that record the payload's SHA-256, to prevent server-side request forgery through
  crafted messages.
* **Payload buckets**: pointers with a bucket and key are read with the consumer's credentials, so
  consumers read (and, with `delete_offloaded_payloads=True`, delete) payloads only in the buckets
  their client offloads to itself, or those listed in `PayloadFetch.allowed_buckets`, so that a
  crafted message cannot have them read or delete other objects. Grant consumers `s3:GetObject`
  (and `s3:DeleteObject`) on the payload buckets only, too. Every S3 call for a payload names the
  account that must own the bucket (`ExpectedBucketOwner`: the client's own account, unless
  `LargePayloads.bucket_owner` or `PayloadFetch.bucket_owners` names another), so a payload bucket
  name that another account registered (after the bucket was deleted, or before it was created)
  fails instead of receiving or serving message bodies.
* **Integrity**: offloaded payloads are verified against the size and SHA-256 recorded in the pointer;
  SQS MD5 digests of message bodies and attributes are verified.
* **Secrets**: fanferro never logs message bodies or credentials. Decode errors, which are logged
  and recorded in `fanferro.dead-letter`, name paths and types, not the values of a body (keys of a dict are part of a path, and the texts of your own validators are kept). Reprs show
  the size of bodies and the names of attributes and headers, not their values, and the host of a
  presigned URL, not the URL; presigned URLs are redacted from HTTP error messages too.
  `Credentials.__repr__` hides the secret key.
* **Log and terminal injection**: log texts of events and the output of `fanferro dlq` escape the
  unprintable characters of what messages hold (ids, types, error messages, bodies).
* **Queue policies**: subscriptions allow only the subscribed topics to send to the queue, listed by
  their ARNs in one statement (`aws:SourceArn`). `subscription.delete()` takes its topic out again
  once no other subscription of the topic delivers to the queue, and
  `queue.prune_topic_permissions()` takes out those that no longer deliver to it (subscriptions deleted otherwise, or no longer declared).
* **Dead-letter redrive**: `redrive()` and `fanferro dlq redrive` move a message back to the queue
  SQS recorded as its source, or to the `source` of its `fanferro.dead-letter` attribute only when
  that queue's `RedrivePolicy` names the dead-letter queue, since the sender of a message can set
  its attributes. `types` and `reason` select messages by what they say about themselves, which their
  sender chooses too: look at a `dry_run` before deleting from a queue that untrusted senders reach.
* **Untrusted input**: message bodies are parsed by the configured codecs; prefer validating codecs
  (pydantic, msgspec) for messages from other trust domains. Whatever a body holds (nesting too deep
  to parse, numbers out of range, invalid bytes), the built-in codecs, `message.json()` and body
  matchers fail with `DecodeError`. Pydantic validates every item of a collection and keeps an error
  of about 400 bytes for each missing or wrong field, before fanferro sees any: 1 MiB of `{}` for a
  `list[Item]` of twenty required fields takes 3 GB and three seconds. Each error copies the keys on
  the way to it too, so a long key before a list of wrong items makes gigabytes of a body of 100 kB,
  or ends the process. Annotate the collections of messages from other trust domains with
  `pydantic.FailFast()` (`Annotated[list[Item], FailFast()]`), which stops at the first wrong item, or
  use msgspec structs or dataclasses, whose codecs stop there anyway. Values senders choose are
  bounded where fanferro keeps them: a `fanferro.attempt` counts as 0 to 1,000,000,000 attempts (its
  own envelopes publish none, but whoever may call `sqs:SendMessage` on the queue, or `sns:Publish` on a topic whose
  subscription uses raw message delivery, can set it, and so have that message of theirs given up after
  fewer attempts, in every such queue of the topic),
  cached decoders are capped per content type, and idempotency keys of ids longer than 200 characters
  are their SHA-256.
* **What a message can cost**: a message is at most 1 MiB, but one that points to a payload in S3
  makes the consumer hold up to `PayloadFetch.max_bytes` (64 MiB), before it is decoded, and by
  default a URL may name any bucket's object, a sender's own too. A consumer holds up to 30 messages
  by default, which is 2 GB: `concurrency`, `prefetch`, and ten more while a second receive loop
  runs. Where senders are not trusted, lower `max_bytes` to what your messages need, and set
  `allowed_url_hosts` to the hosts of your own buckets, such as
  `my-bucket.s3.eu-west-1.amazonaws.com`: a wildcard, or a host that serves every bucket
  (`s3.eu-west-1.amazonaws.com`), lets senders name theirs.
* **Numbers that collide**: integers, `Decimal` and `UUID` values, and tuples of them, can be chosen to
  collide in Python's hash tables. In a body of 1 MiB they take ten seconds or more to go into a
  `set[int]` or to become the keys of a `dict[int, ...]`, whatever the codec, and four times as long
  for twice the size. The event loop stands still meanwhile. From senders you do not trust, take a
  `list[int]` or text keys, which do not have the problem.
* **Message ids** are the sender's to choose, and so is the default key of the idempotency
  middleware, the queue's name and the message's id: whoever can send to a queue and guesses the id
  of somebody else's message can have it skipped as a duplicate. Where senders do not trust each
  other, give each a queue. A `key=` that takes `message.sqs_message_id` is safe too, as SQS chooses
  that id, but it does not recognize a message that its publisher sent twice.
* **SNS signatures**: consumers unwrap the SNS notifications of standard topics and handle
  subscription confirmations only when SNS signed them (`Client(verify_sns_signatures=True)`, the
  default): the signing certificate is fetched only over HTTPS from the SNS endpoint of the topic's
  region, and the signature (`SignatureVersion` 1 or 2) is checked over the fields SNS signs. Other
  documents fail to decode, with one exception: **SNS does not sign the notifications of FIFO
  topics**, so one without any signature whose topic's name ends in `.fifo` is unwrapped, and whoever
  can send to the queue, or publish to a topic it subscribes to with raw delivery, can write one.
  `message.topic_verified` is `False` for it: `message.topic_arn` is then what the sender wrote. Use
  `sns_unwrap=False` on consumers of queues that only get raw deliveries. A signature proves the
  topic's ARN and the body, not the message attributes, and anyone can have a topic of the same name
  in another account: compare the whole ARN where it matters. See
  [SNS subscriptions](docs/guides/consuming.md#sns-subscriptions).
  Bodies shaped like SNS notifications are also unwrapped only when they arrive without SQS message
  attributes of their own, as SNS delivers them, so that they cannot replace the attributes SNS
  filter policies matched. `auto_confirm_subscriptions` confirms only subscriptions to the topics
  the client subscribes the queue to. Clients of emulators that do not sign turn verification off.
* **Message metadata is not authenticated**: types, ids, sources and the shape of AWS notifications
  are what the sender wrote (the topic is SNS's when `message.topic_verified` is `True`). The queue policy,
  which says who may send to a queue, is the trust boundary.
