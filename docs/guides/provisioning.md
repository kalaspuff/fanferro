# Provisioning

Resources are declared on the client and resolved lazily (first use) or up front (`async with
client`, `await client.provision()`), according to a `Provisioning` policy.

```python
client = fanferro.Client(provisioning=fanferro.Provisioning.existing())   # default for all resources

orders = client.topic("orders", attributes=fanferro.TopicAttributes(encryption=fanferro.Kms("alias/aws/sns")))
worker = client.queue(
    "orders-worker",
    attributes=fanferro.QueueAttributes(visibility_timeout=60, message_retention=timedelta(days=4)),
    dead_letter=fanferro.DeadLetterQueue("orders-worker-dlq", max_receive_count=8),
    tags={"team": "orders"},
    provisioning=fanferro.Provisioning.ensure(),        # this queue is owned by the app
)
client.subscription(orders, worker, filter_policy={"fanferro.type": ["orders.created.v1"]})
```

Declaring a resource again returns the same handle; settings that differ from the first declaration
raise `ConfigurationError` (configure each resource in one place). Settings compare by value:
built-in envelopes and codecs with the same settings are equal (`CloudEvents() == CloudEvents()`),
custom ones as their `__eq__` says (by identity unless they define it). Several queues can share a
dead-letter queue: the first declaration of it sets its attributes, and later `DeadLetterQueue`s of
the same name may only repeat them.

A subscription declared after the client provisioned (inside `async with client`, or after `await
client.provision()`) is resolved before its topic's next `publish`, `publish_batch` or `prepare`,
or when a consumer of its queue starts, whichever comes first: SNS delivers a message only to the
subscriptions that exist when it is published, so one published earlier would reach no queue. A
late subscription its policy cannot resolve (`"log"`) stays pending and is tried again, with
backoff, by later publishes; one that raises (`ProvisioningError`, AWS errors) fails that publish
and is tried again, with backoff, by later ones. Subscriptions declared on a client that never
provisioned everything (`auto_provision=False`) are resolved only by `provision()`,
`subscription.resolve()` or a consumer of their queue.

## What happens

For every resource: **lookup** (`GetQueueUrl`, `GetTopicAttributes` by ARN derived from the account
id, `ListSubscriptionsByTopic`) → **verify** (read attributes and tags, compute drift) →
**update** drifted mutable attributes and tags (if `update`) → **create** when missing (if
`create`). Queues provision their dead-letter queue first and set `RedrivePolicy`. Subscriptions
also make sure the queue policy lets the topic send (`manage_queue_policy`), including the
subscription's own dead-letter queue: one statement, `fanferro-sns-topics`, lists the queue's topics
under `aws:SourceArn`. A queue `policy` in `QueueAttributes` is compared and updated together with
that statement, so provisioning the queue never revokes a subscription's permission.

SQS allows
[8,192 bytes](https://docs.aws.amazon.com/AWSSimpleQueueService/latest/SQSDeveloperGuide/quotas-policies.html)
in a queue's policy, which is room for about 100 topics with names of 40 characters (134 with names of
20, 26 with names of 256), less what the queue's own `policy` takes. A topic that does not fit is a
`ProvisioningError`, before that queue's policy is written, and the topic is not subscribed. (When the policy
that is full is that of the subscription's own dead-letter queue, the subscription itself was made.) For more
topics, write one statement for all of them into the queue's `policy`
(`"Condition": {"ArnLike": {"aws:SourceArn": "arn:aws:sns:*:111111111111:orders-*"}}`): provisioning lists no
topic that the policy already allows. When the statement does not fit beside the list, as many of the topics
it allows as that takes leave the list, and the report's actions say how many. **Removing the statement
again cuts off the topics that only it allows**, and SNS drops their messages, until their subscriptions are
provisioned again: do that in the same run.

Only statements that allow are looked at. A topic that a `Deny` in the policy refuses counts as allowed when
fanferro's list has it, and its messages are dropped.

Versions up to 0.12 added a statement for each topic, of which SQS allows 20. They still count, and the next
write that is due anyway merges them into the list (the report's actions say so); nothing is written, and no
drift reported, only because of how the topics are grouped. An older version may go on sharing the queue: it
takes the listed topics for allowed. Its `subscription.delete()` and `prune_topic_permissions()` leave the
permission of a listed topic behind, and for two minutes after it subscribed a topic itself, it may write a
statement for that topic once more when it changes the policy (another topic, or a queue's `policy`).

`client.provision()` (and so `async with client`) resolves the buckets, topics and queues
concurrently, up to 8 at a time, and then the subscriptions, so a service's startup waits for a few
round trips rather than for every call in turn. A dead-letter queue comes with the report of the
queue that provisioned it, without being looked up again. Subscriptions of the same queue (or
dead-letter queue) run one after another, in declaration order. When a resource raises, the others
of its round still finish first; the error of the first such resource in declaration order is
raised (when a bucket, topic or queue raises, the subscriptions are not provisioned). Events of
different resources may arrive in any order.

A subscription rewrites the policy of its queue (and of its own dead-letter queue)
read-modify-write, so the client lets one subscription at a time do so for each queue, however it
is resolved: by `client.provision()`, `subscription.resolve()`, a consumer starting, or a publish
resolving late subscriptions. Two at once could otherwise drop the topic the other has just
added, and SNS would silently drop that topic's messages.

SQS can answer a read of a queue's attributes with their values from before a recent change: AWS
documents that a change "can take up to 60 seconds for most of the attributes to propagate". A
policy read that way and written back with another topic would drop the topic added just
before. So a client remembers for two minutes the topics of the policy it wrote last to each queue
(its own and those of other processes), the topics it removed, and the statements of the queue spec's
`policy` it wrote (with those that policy replaced), and merges them into every policy it writes,
keeping the statements of other tools; a subscription granted before subscribing is not read again. Whether to write is still
decided from the policy as SQS answered (a topic this client removed recently counts as
missing): a topic of this client's missing from it is written again (a repeated write when the read was stale,
a repair when another process dropped it), and a verify-only run reports what SQS answered.
Deleting a queue with `queue.delete()` forgets what was written to it. Within one client, any
number of subscriptions, deletions, prunings, consumers starting and queue updates in a row keep
every topic's permission.

What remains possible:

* **Two processes changing one queue's policy within a minute of each other** can drop each other's
  topics: SQS has no conditional write, and a read cannot tell a stale policy from one another
  process wrote. Replicas of one service subscribe the same topics, and their last write holds all
  of them, so they converge; services that subscribe *different* topics to a shared queue, or a
  queue `policy` changed in one deployment while another subscribes, can race. Provision a queue's
  subscriptions from one place (the service that consumes it, or one deployment step), or
  provision again a minute later: each run adds back what is missing, and a `verify`-only run
  (`Provisioning(create=False, update=False)`) reports a missing permission as drift
  (`QueuePolicy(<queue arn>)`).
* **A topic another process allows within two minutes of this client removing it** (subscribed
  again elsewhere right after `subscription.delete()` here) is removed again when this client next
  changes that queue's policy; provisioning the other process again restores it.
* **A topic another process removes within two minutes of this client writing the policy** is
  allowed again when this client next changes it. That is harmless without a subscription, and
  `queue.prune_topic_permissions()` removes it. For the same reason, a policy that was full stays so for
  this client for up to two minutes after another process made room in it, for provisioning as well as for
  `subscription.delete()` and `queue.prune_topic_permissions()`; the error says so. Try again then.
* Other attributes (`RedrivePolicy`, KMS settings, topic and subscription attributes) are written
  whole from the spec rather than changed from what is read, so a stale read only repeats a write.

`subscription.delete()` unsubscribes and, with `manage_queue_policy`, takes its topic out of
fanferro's statement in the policies of its queue and its dead-letter queue, unless another
subscription of that topic still delivers to the queue (as its endpoint or its dead-letter queue):
a topic the application stopped listening to cannot deliver to the queue again if someone
subscribes the queue to it once more (the owner of a topic in another account can, and
`auto_confirm_subscriptions` would confirm it). Provisioning keeps the topics of subscriptions
that are no longer declared, since another process may own them; `await
queue.prune_topic_permissions()` removes those that SNS no longer lists a subscription to
the queue for (no longer declared, removed by another tool, or of a deleted topic) and returns
their ARNs. Statements that somebody else wrote are never touched, nor is one of fanferro's that
somebody changed.

## Policies

| Preset | lookup | verify | create | update |
| --- | --- | --- | --- | --- |
| `Provisioning.existing()` (default) | ✓ | ✓ | | |
| `Provisioning.create_missing()` | ✓ | ✓ | ✓ | |
| `Provisioning.ensure()` | ✓ | ✓ | ✓ | ✓ |
| `Provisioning.assume()` | | | | |

`assume()` makes no API calls: URLs/ARNs are derived from names, region and account id (pass
`account_id=` to the client to avoid an STS call). Subscriptions are assumed to exist as declared
(their ARN stays unknown, so `subscription.delete()` needs another policy); a consumer needs none declared, unless it is to
[confirm one](#the-topics-team-subscribes). Use it for
least-privilege deployments. A consumer of such a queue does not learn the queue's visibility timeout and receives with 30
seconds: pass `client.consumer(queue, visibility_timeout=...)` for another. Nor does it know a redrive policy that is not
declared: name the dead-letter queue (`dead_letter=DeadLetterQueue(...)`).

## Failure modes

Before a failure counts, provisioning tries a resource again, up to 5 times in all with about 0.5,
1, 2 and 4 seconds between attempts, when AWS throttled a call or failed transiently (after the
AWS SDK's own retries), or answered that a queue or topic does not exist that provisioning had just
created or resolved. AWS makes a new queue usable by every call only after a moment, so the
subscriptions of a queue created a moment earlier can otherwise fail. Each attempt finds what an
earlier one created. Every retry emits a `resource.retried` event (warning) with the error,
`attempt` and `delay`. While AWS still throttles after that, `async with client` tries what was
throttled again, up to 30 seconds later each time, for up to `Client(startup_patience=...)` (5
minutes); a resource that is first used by a publish or `resolve()` raises instead. Other errors,
such as access denied, invalid attributes, or a queue name deleted less than 60 seconds ago, fail
at once.

Each policy has `on_missing`, `on_drift` and `on_error`, each one of:

* `"raise"` - raise `ProvisioningError` (with `.report`). Default for missing resources and errors.
* `"log"` - emit `resource.missing` / `resource.drift` / `resource.failed` and continue. Missing
  resources raise `ResourceUnavailableError` on use and are looked up again later (with backoff),
  so the application recovers when infrastructure appears. Default for drift.
* `"ignore"` - like log, without the event.
* `fanferro.Fallback(handler)` - call `handler(ProvisioningFailure)` (sync or async); return a
  `QueueInfo`/`TopicInfo` to use instead (e.g. a shared fallback queue) or `None`.

```python
async def regional_fallback(failure: fanferro.ProvisioningFailure) -> fanferro.TopicInfo | None:
    return await other_region_topic.resolve()

orders = client.topic("orders", provisioning=fanferro.Provisioning(on_missing=fanferro.Fallback(regional_fallback)))
```

Reports: `await client.provision()` returns a `ProvisioningReport` per resource (status `found`,
`created`, `updated`, `assumed`, `missing`, `failed`; `drift`; `actions`) or the error;
`resource.last_report` keeps the latest. Teardown helpers: `topic.delete()`, `queue.delete()`,
`queue.purge()`, `subscription.delete()`. SQS refuses to create a queue of the same name for 60
seconds after deleting it, and allows one purge of a queue every 60 seconds: both fail with a
retryable `ThrottledError` (in a `ProvisioningError` when provisioning creates the queue), on the
in-memory broker too.

## Topics and queues of two accounts

SNS delivers to a queue of another account when three things are in place: the queue's policy lets
the topic send, the topic's policy lets the account subscribe (or the topic's owner subscribes),
and the subscription is confirmed. It needs no confirmation when the queue's owner makes it, so
prefer that way (AWS documents
[both](https://docs.aws.amazon.com/sns/latest/dg/sns-send-message-to-sqs-cross-account.html)).
SNS drops messages a queue's policy refuses, without telling the publisher or the queue's owner.
Give the subscription a dead-letter queue, which gets them (as a run on AWS confirmed) if its own policy
allows the topic. In the examples, the topic is in account
`222222222222` and the queue in `111111111111`.

### The queue's team subscribes

The topic's team lets the other account subscribe, in the topic's policy:

```python
arn = "arn:aws:sns:eu-north-1:222222222222:orders"
client.topic(
    "orders",
    attributes=fanferro.TopicAttributes(
        policy={
            "Version": "2012-10-17",
            "Statement": {
                "Effect": "Allow",
                "Principal": {"AWS": "111111111111"},
                "Action": ["sns:Subscribe", "sns:GetTopicAttributes", "sns:ListSubscriptionsByTopic"],
                "Resource": arn,
            },
        }
    ),
)
```

Name each action, from
[those AWS lists for topic policies](https://docs.aws.amazon.com/sns/latest/dg/sns-access-policy-language-api-permissions-reference.html#sns-valid-policy-actions):
SNS refuses a policy with `*`, `sns:*` or `sns:Unsubscribe` ("Policy statement action out of service
scope!"), and so does the in-memory broker.

The queue's team declares the topic by its ARN and subscribes its queue to it; provisioning allows
the topic in the queue's policy and subscribes, and nothing has to be confirmed:

```python
orders = client.topic(arn="arn:aws:sns:eu-north-1:222222222222:orders")
client.subscription(orders, client.queue("orders-worker"))
```

`sns:Subscribe` is enough when the topic is declared with `Provisioning.assume()`: provisioning then
subscribes without looking first (SNS answers with the subscription when it exists), and reports it
as `found`, since it cannot tell whether it was there. A policy that only verifies
(`Provisioning.existing()`) needs `sns:ListSubscriptionsByTopic`, and looking up the topic needs
`sns:GetTopicAttributes`. A subscription's dead-letter queue belongs to the account that subscribed.

### The topic's team subscribes

The queue's team lets the topic send, since only its own account can change a queue's policy. It
declares the subscription it expects with `Provisioning.assume()`, so that its consumer confirms it:

```python
arn = "arn:aws:sns:eu-north-1:222222222222:orders"
worker = client.queue(
    "orders-worker",
    attributes=fanferro.QueueAttributes(
        policy={
            "Version": "2012-10-17",
            "Statement": {
                "Effect": "Allow",
                "Principal": {"Service": "sns.amazonaws.com"},
                "Action": "sqs:SendMessage",
                "Resource": "arn:aws:sqs:eu-north-1:111111111111:orders-worker",
                "Condition": {"ArnEquals": {"aws:SourceArn": arn}},
            },
        }
    ),
)
assumed = fanferro.Provisioning.assume()
client.subscription(client.topic(arn=arn, provisioning=assumed), worker, provisioning=assumed)
client.consumer(worker, router, auto_confirm_subscriptions=True)
```

The topic's team subscribes the queue without managing its policy:

```python
worker = client.queue(
    "orders-worker", owner_account_id="111111111111", provisioning=fanferro.Provisioning.assume()
)
client.subscription(client.topic("orders"), worker, manage_queue_policy=False)
```

SNS then sends a confirmation request to the queue, and delivers nothing before the queue's consumer
has confirmed it. Until then, the subscription is reported with the drift `PendingConfirmation`
(`resource.drift`; `on_drift="raise"` makes startup fail), and each start that may create resources
asks for the confirmation again: a request is valid for two days, after which SNS removes the
subscription, and one sent before the queue's policy allowed the topic never arrived. SNS neither
lists the ARN of such a subscription nor deletes it, so `subscription.delete()` refuses. Only the
account that made a subscription can read its attributes: declare one that the other team made with
`Provisioning.assume()`.

Either team can remove the subscription. When the other one than made it does, the team that made it
cannot subscribe the queue again
[for 72 hours](https://repost.aws/knowledge-center/sns-cross-account-subscription): leave the removal to
the team that subscribed.

[Test both sides](testing.md#topics-and-queues-of-other-accounts) on one in-memory broker.

## Attributes

`QueueAttributes`: `visibility_timeout`, `message_retention`, `delay`, `receive_wait_time`,
`max_message_size`, `encryption` (`Kms(key_id, data_key_reuse)` or `SqsManagedEncryption()`),
`content_based_deduplication`, `deduplication_scope`, `fifo_throughput_limit`, `policy`,
`redrive_allow_policy`, `extra` (raw AWS names). `max_message_size` limits what is sent to the queue, not
what SNS delivers there: a longer message published to a topic arrives all the same (its consumer cannot send
[copies](failure-handling.md#retry-strategies) of it back to the queue, though).
`TopicAttributes`: `display_name`, `encryption`, `content_based_deduplication`, `tracing`
(`"Active"` for X-Ray), `signature_version`, `max_message_size`, `fifo_throughput_scope`,
`policy`, `delivery_policy`, `archive_policy`, `extra`.
Durations accept seconds or `timedelta`. JSON-valued attributes are compared semantically (in policies, the order
of statements, actions, principals and other lists makes no difference);
`FifoQueue`/`FifoTopic` are immutable and reported as drift instead of updated.

A dead-letter queue's `redrive_allow_policy` says which queues may name it in their
`RedrivePolicy`: `{"redrivePermission": "allowAll"}` (the default), `"denyAll"`, or `"byQueue"` with
1 to 10 `sourceQueueArns`, which must be queues of the same account and Region. SQS refuses any other
policy, also `byQueue` without ARNs and ARNs next to `allowAll` or `denyAll`. It also refuses a queue
that names a dead-letter queue whose policy does not allow it, when creating the queue and when
setting its `RedrivePolicy`. Either is a `ProvisioningError`, from the in-memory broker too.
A queue that names the dead-letter queue already keeps its `RedrivePolicy` when the policy becomes
`denyAll`, so provisioning succeeds as long as nothing about that changes. Creating the queue again fails
until the policy allows it, and so does changing its `max_receive_count` (with `update`); the error says
which ARN to add.

**SQS no longer moves that queue's messages, though, and says so nowhere** (a consumer of the queue does, with a
`config.warning` when it starts). One received `max_receive_count` times
stays in its queue and is received again and again, until it is deleted or its retention ends. A
fanferro consumer still forwards what it gives up on, since it sends the message to the dead-letter queue itself. Whatever
is left to SQS no longer gets there: `DeadLetterPolicy(on_exhausted="leave")` and the other `"leave"` actions, the
messages of `on_exhausted="retry"`, and consumers that don't use fanferro. Assume the same of a `byQueue`
list that a source queue is taken off (a run on AWS showed it for `denyAll`; the in-memory broker does it for
both). So take a queue off the policy only once it no longer names the dead-letter queue.

Provisioning creates a dead-letter queue before its queue, so `byQueue` may name a source queue that
does not exist yet (attributes given to a `DeadLetterQueue` replace its
default 14-day `message_retention`):

```python
from datetime import timedelta

dead_letter = fanferro.DeadLetterQueue(
    "orders-dlq",
    attributes=fanferro.QueueAttributes(
        message_retention=timedelta(days=14),  # attributes replace the 14-day default
        redrive_allow_policy={
            "redrivePermission": "byQueue",
            "sourceQueueArns": ["arn:aws:sqs:eu-north-1:123456789012:orders"],
        }
    ),
)
client.queue("orders", dead_letter=dead_letter)
```

KMS is optional everywhere. With a customer managed key on a queue subscribed to SNS, the key
policy must allow `sns.amazonaws.com` to use it (`kms:GenerateDataKey*`, `kms:Decrypt`) - fanferro
does not modify key policies. The AWS managed key `alias/aws/sqs` cannot be used for such a queue:
its key policy does not allow SNS, and SNS drops the messages without telling anyone. Provisioning
a subscription to a queue encrypted with it emits a `config.warning` event; use a customer managed
key or `SqsManagedEncryption()`. The in-memory broker drops such deliveries too.

## IAM permissions

| Activity | Actions |
| --- | --- |
| Look up what the client declares (every role, unless [`Provisioning.assume()`](#policies)) | `sqs:GetQueueUrl`, `sqs:GetQueueAttributes` (on dead-letter queues too), `sns:GetTopicAttributes`; with declared tags `sqs:ListQueueTags`, `sns:ListTagsForResource`; with declared subscriptions `sns:ListSubscriptionsByTopic`, `sns:GetSubscriptionAttributes` |
| Publish to a topic, also from an outbox | `sns:Publish` |
| Send to a queue, also from an outbox | `sqs:SendMessage` |
| Consume | `sqs:ReceiveMessage`, `sqs:DeleteMessage`, `sqs:ChangeMessageVisibility`, `sqs:GetQueueAttributes` (asked now and then whether [too many messages are in flight](failure-handling.md#too-many-messages-in-flight); a consumer does without, `run_until_idle()` does not) |
| Dead-letter / requeue, and hand back what was not tried (S3 does not answer, or another worker holds the message's idempotency claim; without the permission this counts towards `maxReceiveCount`) | `sqs:SendMessage` on the DLQ / the queue |
| Peek into, redrive or delete from a dead-letter queue | `sqs:ReceiveMessage`, `sqs:ChangeMessageVisibility`; to redrive or delete `sqs:DeleteMessage` and `sqs:GetQueueAttributes`; to redrive `sqs:SendMessage`, `sqs:GetQueueAttributes` and `sqs:GetQueueUrl` on the queues the messages go to |
| Create / update | `sqs:CreateQueue`, `sqs:SetQueueAttributes`, `sqs:TagQueue`, `sns:CreateTopic`, `sns:SetTopicAttributes`, `sns:TagResource`, `sns:Subscribe`, `sns:SetSubscriptionAttributes` |
| Offload large payloads (of an outbox: its relay) | `s3:PutObject`; for `reference="url"` or `"both"` also `s3:GetObject`, and `s3:ListBucket` on the bucket itself, since a presigned URL can do no more than whoever signed it |
| Fetch large payloads (by presigned URL: none) | `s3:GetObject`; on the bucket itself `s3:ListBucket`, without which S3 answers `AccessDenied` for an object that is gone; `s3:DeleteObject` with `delete_offloaded_payloads=True` |
| Payload bucket (`LargePayloads(create_bucket=True)`) | `s3:ListBucket` (`HeadBucket`), `s3:CreateBucket`, `s3:GetBucketLocation` (asked when `HeadBucket` is denied) |
| Keys of your own, on the key: to publish to an encrypted topic, or send to an encrypted queue (dead-letter queues and requeues included) | `kms:GenerateDataKey`, `kms:Decrypt` |
| Keys of your own, on the key: to receive from an encrypted queue | `kms:Decrypt` (for a dead-letter queue also on the keys of the queues that SQS moved messages from) |
| Keys of your own, on the key: to offload to / fetch from a bucket with SSE-KMS | `kms:GenerateDataKey` (and `kms:Decrypt` for presigned URLs) / `kms:Decrypt` |
| Confirm subscriptions (`auto_confirm_subscriptions=True`) | `sns:ConfirmSubscription` |
| Teardown helpers | `sqs:DeleteQueue`, `sqs:PurgeQueue`, `sns:DeleteTopic`, `sns:Unsubscribe`; `subscription.delete()` with `manage_queue_policy` and `queue.prune_topic_permissions()` also `sns:GetSubscriptionAttributes`, `sns:ListSubscriptionsByTopic`, `sqs:GetQueueUrl`, `sqs:GetQueueAttributes`, `sqs:SetQueueAttributes` |

A role gets the rows of everything it does: a service that publishes and consumes needs the first five. With
`Provisioning.assume()` the first is not needed. `sts:GetCallerIdentity`, which the client calls
unless `account_id` is set, needs no permission. When several environments share an account,
`Client(queue_prefix=..., topic_prefix=...)` names their resources apart and lets a policy grant
one environment's resources only: see
[Deployment → Several environments in one AWS account](deployment.md#several-environments-in-one-aws-account).
