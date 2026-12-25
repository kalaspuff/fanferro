# Parity with real AWS

fanferro runs on real AWS, on AWS emulators (MiniStack, LocalStack) and on its in-memory broker.
This page records how each of them behaves where fanferro depends on it, as measured by the probes,
and what fanferro does about each difference. Real AWS is the reference
([ADR 0011](../adr/0011-real-aws-is-the-reference.md)): the in-memory broker follows it, and
fanferro's own tests must not rely on an emulator where the emulator differs.

## The probes

* `scripts/probe_backends.py` drives fanferro's public API on one target (`memory`, `ministack`,
  `localstack`, `aws`) and records facts: outcomes, exception classes, error kinds, codes, HTTP
  statuses, messages, what was delivered where. `compare` lists the facts that differ from the
  first file.
* `scripts/probe_aws_cli.sh` makes the raw SQS, SNS, S3 and STS calls fanferro relies on with the
  AWS CLI and prints normalised outcomes; compare two targets with `diff -u`.

How to run them, and the IAM policy a run on AWS needs, are in the
`fanferro-e2e-testing` skill (`.claude/skills/fanferro-e2e-testing/SKILL.md`). Compare a new
memory run with the recorded AWS run without AWS access:

```bash
uv run python scripts/probe_backends.py run --target memory
uv run python scripts/probe_backends.py compare docs/parity/2026-12-22/probe-aws.json probe-memory.json
```

## Recorded runs

| Directory | Targets | Versions |
| --- | --- | --- |
| [2026-10-31](2026-10-31/) | AWS `eu-north-1`, LocalStack, MiniStack, memory | fanferro 0.6.0, AWS CLI v2, MiniStack 1.5.27, LocalStack 2026.x |
| [2026-10-31-second](2026-10-31-second/) | AWS `eu-north-1` (with the cases of the open questions), memory | fanferro with #146-#154, AWS CLI v2 |
| [2026-11-01](2026-11-01/) | AWS `eu-north-1` (and four reruns of `sns.filter_policies`), LocalStack, MiniStack, memory (no AWS CLI run) | fanferro 0.7.0 with #163-#240, MiniStack 1.5.27, LocalStack pro 2026.10.4 |
| [2026-12-22](2026-12-22/) | AWS `eu-north-1`, MiniStack, memory (these two on 2026-12-23) | AWS: fanferro's main at a5f7971 (0.10.1 up to #417), AWS CLI 2.37.6. MiniStack 1.6.4 and memory: fanferro with #428-#432 too |
| [2026-12-23](2026-12-23/) | AWS `eu-north-1`, MiniStack, memory (the scenarios of the open questions only) | AWS: fanferro 0.11.0. Memory: fanferro with the fix for S12. MiniStack 1.6.4: fanferro 0.12.0 |
| [2026-12-23-second](2026-12-23-second/) | AWS `eu-north-1`, MiniStack, memory (six scenarios of the open questions only) | AWS: fanferro's main after 0.12.0, up to #507. Memory and MiniStack 1.6.4 (2026-12-24): fanferro with #559 too |

The second run used fanferro with the fixes of #146-#154. Where those changed fanferro itself (the 60
second limits as throttling, FIFO ids refused before sending, payload buckets with unknown
credentials), it shows the fixes on AWS; it answered the open questions of the first run.

The third run checked the day's fixes (#163-#240) on every target. Memory and MiniStack answered as
in the earlier runs, apart from fanferro's own changes (FIFO ids refused before sending, M8);
LocalStack's filter matching, which the first run could not reach, differed (S6); and on AWS one
subscription of a topic failed to provision (R1).

The fourth run (2026-12-22) had new cases for `Number` values at the ends of their range and for SQS's
own redrive, and led to M11-M15 and R2. It also confirmed on AWS:

* The signatures of wrapped notifications of standard topics verify (S12).
* `queue.peek()` and `queue.redrive()` bring messages fanferro dead-lettered back to their source,
  without fanferro's metadata and at their first attempt.
* All 20 subscriptions of `sns.filter_policies` were created (R1).

Everything else on AWS answered as in the third run, apart from two changes in fanferro: empty bodies are
refused before the network, and with credentials AWS does not know, provisioning a payload bucket now fails
at `sts:GetCallerIdentity` rather than at S3 (C1).
What the memory broker still answers differently is listed under Q10 (topics of the made-up account
fail in their own way too), S5 (the parser's position), M10 and R2. Its file has no facts for
`sqs.message_move_task` and `sqs.number_range`, which ran on MiniStack and AWS only.

It does not answer two questions: whether signatures of wrapped notifications of FIFO topics verify
(`sns.fifo` subscribes with raw delivery; the fifth run answered it), and whether S3 events that arrive through EventBridge carry
object keys that are not URL-encoded, as fanferro assumes (the sixth run answered it).

The fifth run (2026-12-23) asked AWS what the earlier ones had left open. It showed that SNS does not sign the
notifications of FIFO topics (S12), and that `Queue.redrive()` and `Queue.delete_messages()` by type and reason
leave what they skip visible at once, and in order on FIFO queues, with a wrong count of what was out of reach
(M17). It answered most questions about the policies of queues and topics (Q11, S1, X1, X3, X4, X7), and
those about the limits of attributes, batches and numbers (M12-M14) and what SQS's own redrive does with the
messages fanferro dead-letters (M15).

The sixth run (2026-12-23, 18:41 UTC) ran six scenarios with the credentials of an IAM user. It showed which
actions a topic's policy may not name, which parts of a queue's policy may be missing, and that no ARN
operator holds for an account id (X1, X7). It also showed that SQS moves nothing more to a dead-letter queue
whose policy became `denyAll` (Q11), that SNS delivers a message longer than the queue's maximum (M14), and
that what a queue's policy refuses reaches the subscription's dead-letter queue (X3). It confirmed that one
statement may list 100 topics (X7), how S3's events write object keys (P4), and what `aws:PrincipalArn`
matches for an IAM user (X8).

Each directory holds `probe-<target>.json` (scenarios through fanferro), and those of
runs with the AWS CLI `probe-cli-<target>.txt` (raw calls). Names, account ids, ids, receipt handles and times are
replaced by placeholders; the files contain no credentials.

## Findings

Each finding states what real AWS does (the reference), how the other targets differed, and its
status: **Open** with the planned fix, **Fixed** with the pull request that fixed it, or **No
change** with the reason. "memory" is fanferro's in-memory broker as of the run that found the difference. AWS error texts are
quoted as the services return them; `<v>` stands for a value from the request.

### SQS queues

| ID | Real AWS | Differences | Status |
| --- | --- | --- | --- |
| Q1 | `CreateQueue` and `SetQueueAttributes` refuse out-of-range values with `InvalidAttributeValue` (400) "Invalid value for the parameter `<Name>`.": `VisibilityTimeout` 0-43200, `MessageRetentionPeriod` 60-1209600, `MaximumMessageSize` 1024-1048576, `DelaySeconds` 0-900, `ReceiveMessageWaitTimeSeconds` 0-20 | memory, LocalStack accept them | **Fixed** (#146): memory validates like SQS |
| Q2 | Unknown attribute names, FIFO attributes on a standard queue (`ContentBasedDeduplication`) and changing `FifoQueue` fail with `InvalidAttributeName` "Unknown Attribute `<Name>`." | memory, MiniStack accept them (MiniStack turns the queue FIFO) | **Fixed** (#146): memory validates like SQS |
| Q3 | `FifoThroughputLimit=perMessageGroupId` with `DeduplicationScope=queue`: `InvalidAttributeValue` "Invalid value for the parameter FifoThroughputLimit. Reason: To set FifoThroughputLimit to perMessageGroupId, the DeduplicationScope must be messageGroup." | memory, MiniStack, LocalStack accept it | **Fixed** (#146): memory validates like SQS |
| Q4 | A redrive policy names a dead-letter queue of the other type: `InvalidParameterValue` "Value `<policy>` for parameter RedrivePolicy is invalid. Reason: Dead-letter queue must be same type of queue as the source.."; `maxReceiveCount` 0: "... Reason: Invalid value for maxReceiveCount: 0, valid values are from 1 to 1000 both inclusive." | MiniStack, LocalStack accept the other type; memory's texts differ | **Fixed** (#146): memory uses the AWS texts |
| Q5 | Queue names: `InvalidParameterValue` "Can only include alphanumeric characters, hyphens, or underscores. 1 to 80 in length" (also for a `.fifo` name without `FifoQueue=true`); `FifoQueue=true` without the suffix: "The name of a FIFO queue can only include alphanumeric characters, hyphens, or underscores, must end with .fifo suffix and be 1 to 80 in length." | memory's texts differ; MiniStack accepts invalid names | **Fixed** (#146): memory uses the AWS texts (fanferro validates names before the network anyway) |
| Q6 | A queue encrypted with a KMS key reports `SqsManagedSseEnabled=false` | memory reports `true`; MiniStack omits the attribute | **Fixed** (#146): memory reports `false` |
| Q7 | Creating a queue within 60 seconds of deleting one of the same name fails: `AWS.SimpleQueueService.QueueDeletedRecently` (400) "You must wait 60 seconds after deleting a queue before you can create another with the same name." | memory, MiniStack, LocalStack create it | **Fixed** (#148): memory refuses for 60 seconds; fanferro classifies the error as throttling (retryable) |
| Q8 | A second `PurgeQueue` within 60 seconds fails: `AWS.SimpleQueueService.PurgeQueueInProgress` (403) "Only one PurgeQueue operation on `<queue name>` is allowed every 60 seconds." | memory, MiniStack, LocalStack purge again | **Fixed** (#148): memory refuses for 60 seconds; fanferro classifies the error as throttling (retryable) |
| Q9 | A missing queue is `AWS.SimpleQueueService.NonExistentQueue` with status 400 "The specified queue does not exist." | memory reports status 404; MiniStack 1.5.27 added "for this wsdl version" (1.6.2 and later do not) | **Fixed** (#150): memory reports 400 |
| Q10 | A queue URL or owner id of an account that does not exist (`123456789012`): `InvalidAddress` (404) "The address https://sqs.`<region>`.amazonaws.com/ is not valid for this endpoint." | memory, emulators: `NonExistentQueue` | No change: an artefact of the made-up account; queues of real accounts answer `NonExistentQueue` or access denied |
| Q11 | A dead-letter queue's `RedriveAllowPolicy` (2026-12-23): a source it does not allow (`denyAll`, or `byQueue` without its ARN) is refused, on `CreateQueue` and `SetQueueAttributes`, with `InvalidParameterValue` "Value RedrivePolicy(maxReceiveCount=3, deadLetterTargetArn=`<arn>`) for parameter RedrivePolicy is invalid. Reason: The value for the dead-letter queue's RedriveAllowPolicy attribute prevents you from completing this request.", SQS's own rendering of the policy, not the JSON it was sent. `byQueue` may name queues that do not exist, 10 at most. What is no such policy (no JSON object, `{}`, an unknown key or permission, `sourceQueueArns` that are no list) is `InvalidAttributeValue` "Invalid value for the parameter RedriveAllowPolicy. Reason: Amazon SQS can't create the redrive allow policy, as it’s in an unsupported format."; one that breaks a rule is `InvalidParameterValue` "Value `<policy>` for parameter RedriveAllowPolicy is invalid. Reason: Amazon SQS can't create the redrive allow policy. `<reason>`": ARNs with another permission, `byQueue` without ARNs or with an empty list, 11 ARNs, a name that is no ARN, a queue of another account or Region. SNS may use a queue with `denyAll` as a subscription's dead-letter queue. A source that named the queue before its policy became `denyAll` keeps its `RedrivePolicy` and is still among `ListDeadLetterSourceQueues`, but creating it again and setting its `RedrivePolicy`, even to what it is, are refused as above, and SQS no longer moves its messages there: with `maxReceiveCount` 1, one was received five times (sixth run); a move task brings back to it what SQS moved before | MiniStack 1.6.4 refuses a source that a `byQueue` policy does not list, as AWS does, but accepts sources under `denyAll` and every malformed policy. memory (#426) took `{}`, unknown keys, `byQueue` without ARNs and ARNs of anything, and had one error for the others | **Fixed**: memory refuses the same policies with the same codes and texts; it also takes an ARN of another service for no ARN, and `null` for no list. It went on moving messages of a source its dead-letter queue no longer allows: **Fixed**, for `denyAll` and, assumed, for a `byQueue` list that lost the source |

### SQS messages and receipt handles

| ID | Real AWS | Differences | Status |
| --- | --- | --- | --- |
| M1 | `Number` attributes come back without leading and trailing zeros (`1.50` as `1.5`, `3.0` from SNS as `3`); `MD5OfMessageAttributes` of a received message is computed over the values as returned, the one `SendMessage` returns over the values as sent. The second run confirmed `-0.50` as `-0.5`, `0.000` as `0`, `.5` as `0.5` and `100` as `100`. | memory, emulators return the value as sent | **Fixed** (#149): memory returns normalised numbers with their MD5 |
| M2 | Standard queue, message received again after its visibility timeout ran out: the earlier receipt handle still works: `ChangeMessageVisibility` succeeds, `DeleteMessage`/`DeleteMessageBatch` succeed and delete the message; a visibility change with the earlier handle applies to the message (second run) | memory: batch entry `InvalidParameterValue` "The receipt handle has expired." and the message stays; MiniStack: `ReceiptHandleIsInvalid`; LocalStack like AWS | **Fixed** (#147): memory follows AWS |
| M3 | FIFO queue, same situation: the earlier handle fails; batch entries `ReceiptHandleIsInvalid` "The receipt handle has expired"; single calls `InvalidParameterValue` "Value `<handle>` for parameter ReceiptHandle is invalid. Reason: The receipt handle has expired." | memory: `InvalidParameterValue` for deletes, "The input receipt handle is invalid." for visibility changes; MiniStack: `ReceiptHandleIsInvalid` "The input receipt handle is invalid."; LocalStack accepts the handle for deletes | **Fixed** (#147): memory uses the AWS codes and texts |
| M4 | `ChangeMessageVisibility` for a deleted message: `InvalidParameterValue` "Value `<handle>` for parameter ReceiptHandle is invalid. Reason: Message does not exist or is not available for visibility timeout change." | memory, MiniStack: `ReceiptHandleIsInvalid` | **Fixed** (#147): memory follows AWS |
| M5 | A handle that is no receipt handle: single calls `ReceiptHandleIsInvalid` (404) "The input receipt handle is invalid."; batch entries "The input receipt handle "`<handle>`" is not a valid receipt handle." | memory's batch text differs | **Fixed** (#147): memory uses the AWS text |
| M6 | `ChangeMessageVisibility` on a standard-queue message that is visible again (released with timeout 0), with its latest handle, succeeds and hides it again. A FIFO queue answers `InvalidParameterValue` "Value `<handle>` for parameter ReceiptHandle is invalid. Reason: The receipt handle has expired." (second run) | memory: `MessageNotInflight` | **Fixed** (#147) for standard queues, (#158) for FIFO queues: memory answers like SQS (`ReceiptHandleIsInvalid` "The receipt handle has expired" in batches) |
| M7 | Visibility limits: a timeout over 43200: `InvalidParameterValue` "Value 43201 for parameter VisibilityTimeout is invalid. Reason: VisibilityTimeout must be an integer between 0 and 43200."; a timeout that ends more than 12 hours after the receive: "Value 43200 for parameter VisibilityTimeout is invalid. Reason: Total VisibilityTimeout for the message is beyond the limit [43200 seconds]." | memory checks only the first; emulators neither | **Fixed** (#147): memory checks both (fanferro's heartbeats already stop 12 hours after the receive) |
| M8 | FIFO `MessageGroupId` and `MessageDeduplicationId`: 1-128 alphanumeric or punctuation characters, else `InvalidParameterValue` "Value `<v>` for parameter MessageGroupId is invalid. Reason: MessageGroupId can only include alphanumeric and punctuation characters. 1 to 128 in length." | fanferro sends them unchecked; memory, MiniStack accept them | **Fixed** (#151): fanferro validates them before sending (architecture invariant 6); memory refuses them like SQS |
| M9 | Batch entry errors carry only the service's text, e.g. `EmptyValue` "No Value Found for SendMessageBatchRequestEntry.2.MessageBody."; a too large message: "One or more parameters are invalid. Reason: Message must be shorter than 1024 bytes." | memory's entry texts include fanferro's own error formatting; its size text lacks the first sentence | **Fixed** (#150): memory uses the AWS texts. Attribute names, numbers and receive parameters SQS refuses keep the broker's texts: fanferro refuses them before the network with its own |
| M10 | A long poll that is aborted on the client goes on on the server until its wait time ends, and a message sent meanwhile goes to it: it comes back after its visibility timeout, with a receive count of 2 (ADR 0007; the receive count is from the second run) | memory: the poll ends with the connection; MiniStack (seen with 1.6.1) and LocalStack like AWS | **Fixed** (#155) as an option: `MemoryBroker(orphaned_polls=True)` serves aborted polls like SQS, and the engine protects released messages on any backend that does. Off by default, so that tests that stop a consumer and go on at once do not wait for visibility timeouts |
| M11 | A `Number` value of more than 38 digits fails: SQS `InvalidParameterValue` "Message (user) attribute 'n' number value [`<v>`] must contain fewer than 38 precision digits.", SNS `ParameterValueInvalid` "Message attribute 'n' number value [`<v>`] must have less than 38 precision digits." 38 digits pass (second run). Trailing zeros count: 10^126 written as a 1 and 126 zeros fails with this error (2026-12-22) | memory counted significant digits only; emulators accept them all | **Fixed** (#160, #429): fanferro sends such a number without its trailing zeros (10^40 as `1E+40`) and refuses more than 38 significant digits before sending (architecture invariant 6); memory refuses what AWS refuses, with its texts |
| M12 | `Number` values out of range fail: SQS `InvalidParameterValue` "Message (user) attribute 'n' number value [`<v>`] must be between 10^-128 and 10^126.", SNS `ParameterValueInvalid` "Message attribute 'n' number value [`<v>`] scale must be 10^-128 and 10^126." Refused: `1E+126` and `-1E+126` (the documentation includes 10^126), `1E+127`, `1E-129`, `1e+300`, `1e-300`, and `0E-200`. Accepted and written out in full: `1E-128`, `-1E-128`, `1e+16` (2026-12-22), `1.5E-128`, `1E+40`, `9.9E+125` (2026-12-23). In a batch such a value, or one with too many digits, fails its entry on SQS, and the whole `PublishBatch` on SNS (2026-12-23) | memory, MiniStack accept them all; fanferro and memory (#429) refused `1.5E-128`, for its 129 decimal places | **Fixed** (#361, #429, and since the fifth run by value): see [the rule for `Number` values](#the-rule-for-number-values). **Fixed**: when SNS refuses a batch call as invalid, fanferro sends its entries one by one, so that only those SNS refuses fail (on a FIFO topic also the later ones of their group); it checks numbers before the network, but not everything SNS does (a topic's maximum size it was not told, say). Memory refuses the whole call too |
| M13 | A message has at most 100 attributes (2026-12-23). SQS refuses 101 with `InvalidParameterValue` "Number of message attributes [101] exceeds the allowed maximum [100].", in a batch for that entry only. SNS takes 101, alone and in a batch, drops the message for raw subscriptions without an error, and delivers it wrapped with all 101. SQS's limit was 10 on 2026-10-31, and 11 passed on 2026-12-22 | fanferro and memory stopped at 10; MiniStack (1.5.27 to 1.6.4) and LocalStack take 11, MiniStack 101 too | **Fixed** (#430): fanferro refuses more than 100, its own included, before the network, for queues and topics, and memory answers like AWS |
| M14 | A queue's `MaximumMessageSize` limits each message, not a batch: two messages of 600 bytes in one `SendMessageBatch` to a queue of at most 1024 bytes are accepted (2026-12-22). The call is limited to 1 MiB in all, exactly: `AWS.SimpleQueueService.BatchRequestTooLong` "Batch requests cannot be longer than 1048576 bytes. You have sent 1048577 bytes." A topic's `MaximumMessageSize` (256 KiB unless set) limits the messages of a `PublishBatch` together, exactly: `BatchRequestTooLong` "The length of all the messages put together is more than the limit.", also for a single entry over it, where `Publish` answers `InvalidParameter` "Invalid parameter: Message too long" (2026-12-23). A message of 1 MiB arrives through a wrapped subscription, although its notification is longer than that, and a raw one of about 2,000 bytes in a queue of at most 1,024 (sixth run) | fanferro split queue batches by the queue's maximum; memory did not check a topic's batch total, and its text was that of the API reference; MiniStack 1.6.4 limits a queue's batches like AWS, but not a topic's, nor its messages by the topic's maximum: it refuses those over 256 KiB whatever the topic allows | **Fixed** (#431): fanferro fills queue batches up to 1 MiB and topic batches up to the topic's maximum. **Fixed**: memory uses AWS's texts, and takes a notification longer than 1 MiB on a queue with that maximum. Memory sent what was longer than a lower maximum to the subscription's dead-letter queue: **Fixed**, SNS's deliveries have no limit there (assumed for wrapped ones, as only a raw one was tried) |
| M15 | SQS's own redrive (`StartMessageMoveTask`) of two messages that a fanferro consumer had sent to the dead-letter queue (2026-12-23): without a destination the task ends `FAILED` with `CouldNotDetermineMessageSource` and moves nothing; with a queue as its destination it moves both, with all their attributes, `fanferro.dead-letter` and `fanferro.attempt` among them. That is what AWS [documents](https://docs.aws.amazon.com/AWSSimpleQueueService/latest/SQSDeveloperGuide/troubleshooting-dlq-redrive.html). Messages that SQS's redrive policy put there go back to their source without a destination. A finished task may still report 0 messages moved, although all have arrived, and the dead-letter queue may still count them. In the run of 2026-12-22 nothing arrived within 48 seconds of either task. Why is not known: its first task started within a second or two of the messages' arrival, perhaps before SQS counted them, and the status recorded for the second may be the first's | MiniStack 1.6.4 answers alike, with counts that are current; memory has no such operation | **Documented** (#432, corrected after the fifth run): the failure guide, the usage guide and the skill say to prefer `Queue.redrive()` or `fanferro dlq redrive`, which needs no destination and gives a fresh retry budget |
| M16 | A queue has at most about 120,000 messages in flight. On a standard queue a short poll then fails with `OverLimit` (400), and a long poll returns no messages and no error until the queue is below the limit; a FIFO queue returns no error (documented, not probed: [standard queues](https://docs.aws.amazon.com/AWSSimpleQueueService/latest/SQSDeveloperGuide/quotas-queues.html), [FIFO queues](https://docs.aws.amazon.com/AWSSimpleQueueService/latest/SQSDeveloperGuide/quotas-fifo.html), [long polls](https://docs.aws.amazon.com/AWSSimpleQueueService/latest/SQSDeveloperGuide/sqs-visibility-timeout.html), [`ReceiveMessage`](https://docs.aws.amazon.com/AWSSimpleQueueService/latest/APIReference/API_ReceiveMessage.html)). The page on the visibility timeout names `OverLimit` for short polls right after a sentence on FIFO queues, without excluding them. AWS does not say: what a FIFO queue returns instead, the text of `OverLimit`, whether a short poll fails also when no message is visible, what a receive just below the limit returns, or how approximate the limit is | memory handed out any number; MiniStack 1.6.4 does too | **Fixed** (#427): memory has the limit, exact, 120,000 by default and lower with `MemoryBroker(in_flight_limit=...)`. Assumed: a FIFO queue returns no messages, a short poll fails at the limit whether or not messages are visible, and a receive gets at most what is left below it. Consumers warn (`receive.in_flight_limit`), and redrives, deletes and peeks fail rather than take it for an empty queue. Not modelled: a FIFO queue looks for available message groups in its first 120,000 messages only ([message groups](https://docs.aws.amazon.com/AWSSimpleQueueService/latest/SQSDeveloperGuide/avoid-backlog-with-the-same-message-group-id.html)) |
| M17 | The message counts of `GetQueueAttributes` lag (AWS [says](https://docs.aws.amazon.com/AWSSimpleQueueService/latest/APIReference/API_GetQueueAttributes.html) that they are approximate and settle about a minute after the last change). A run of `Queue.redrive(types=...)` on a FIFO queue of 12 messages that had moved 2 and held 8 read 12 visible messages at its end, where 2 were (2026-12-23). A count read after a move task still included the messages it had moved, which consumers had received by then | memory, MiniStack: the counts are current | **Fixed**: `unreached` was that count. Redrives and deletes on a FIFO queue now wait for up to 10 seconds until SQS counts the messages they hold as in flight, and leave out those it still counts as visible; the number is an estimate all the same. `MemoryBroker.lag_message_counts()` lags like SQS |

### SNS

| ID | Real AWS | Differences | Status |
| --- | --- | --- | --- |
| S1 | Errors use the code `InvalidParameter`: topic names "Invalid parameter: Topic Name" (also a `.fifo` name without `FifoTopic=true`, or the reverse); an existing topic "Invalid parameter: Attributes Reason: Topic already exists with different attributes"; `ContentBasedDeduplication` on a standard topic "Invalid parameter: Attributes Reason: Unknown attribute ContentBasedDeduplication"; `SignatureVersion` 3: "Invalid parameter: Attributes Reason: SignatureVersion: Invalid value '[3]'. Must be 1 or 2." (`SetTopicAttributes`: "Invalid parameter: SignatureVersion: ..."); `MaximumMessageSize` 1023 or 1048577: "Invalid parameter: Attributes Reason: MaximumMessageSize: 1023 is not an integer between 1024 and 1048576 bytes" (2026-12-23); changing `FifoTopic`: "Invalid parameter: AttributeName" | memory uses `InvalidParameterValue`, other texts, and accepts the attributes; MiniStack accepts most and turns a topic FIFO; LocalStack accepts `ContentBasedDeduplication` and `SignatureVersion` 3 | **Fixed** (#152; since the fifth run also for `MaximumMessageSize`): memory follows AWS |
| S2 | Topics report `Policy` (the default policy) and `EffectiveDeliveryPolicy`; subscriptions report `SubscriptionPrincipal`, and `FilterPolicyScope=MessageAttributes` once they have a filter policy | memory omits them | **Fixed** (#152, #159): memory reports them, with AWS's default values and the default `Policy` in AWS's text. No change: `SubscriptionPrincipal` is the subscriber's IAM ARN on AWS, while the broker has no caller and reports the account root |
| S3 | Every topic operation with a topic ARN of another region (`Publish`, `PublishBatch`, `GetTopicAttributes`, `SetTopicAttributes`, `Subscribe`, `ListSubscriptionsByTopic`, `DeleteTopic`; second run) answers `InvalidParameter` (400) "Invalid parameter: TopicArn" | memory, MiniStack: `NotFound`; LocalStack like AWS | **Fixed** (#152, #159): memory follows AWS in every topic operation |
| S4 | Subscribing a FIFO queue to a standard topic: "Invalid parameter: Invalid parameter: Endpoint Reason: FIFO SQS Queues can not be subscribed to standard SNS topics"; again with other attributes: "Invalid parameter: Attributes Reason: Subscription already exists with different attributes" | memory's code and texts differ; MiniStack accepts both (1.6.2 and later refuse the second like AWS) | **Fixed** (#152): memory follows AWS (fanferro refuses the first before the network) |
| S5 | Filter policies are validated with "Invalid parameter: Attributes Reason: FilterPolicy: `<reason>`": "Unrecognized match type glob", "Filter policy can not have more than 5 keys", "Filter policy is too complex", "Value of > must be numeric", "Empty arrays are not allowed", "exists match pattern must be either true or false.", "failed to parse JSON. ..."; nested in the attribute scope: "Invalid parameter: Attributes Reason: Filter policy scope MessageAttributes does not support nested filter policy" | memory refuses the same policies with other texts; MiniStack accepts them all; LocalStack does not support `wildcard` | **Fixed** (#152): memory uses the AWS reasons, without the position that SNS adds to some; for a policy that is no JSON: after "failed to parse JSON." it gives its own parser's reason and position, not SNS's ("... at [Source: ...; line: 1, column: N]", which differs between AWS APIs) |
| S6 | Filter policy matching, 19 policies (attributes and body, every operator) over 8 messages | memory matches AWS exactly; MiniStack and LocalStack let numeric operators match `String` attributes; LocalStack matches no message with an exact number (`{"price": [15]}`) and does not support `wildcard` (third run) | No change |
| S7 | With `TracingConfig=Active`, SNS passes the X-Ray trace header on with its own `Parent` (same `Root` and `Sampled`); with `PassThrough` unchanged | memory passes it unchanged; MiniStack drops it | **Fixed** (#153): memory replaces `Parent` on active topics |
| S8 | SNS does not deliver to a queue encrypted with the AWS managed key `alias/aws/sqs` (its key policy cannot allow SNS); nothing reports it | memory, emulators deliver | **Fixed** (#153): memory drops such deliveries; provisioning emits a `config.warning` for such subscriptions |
| S9 | Notifications (raw delivery off) keep `Number` values as published (`3.0`) and carry `Binary` values in base64; the document is pretty-printed | memory like AWS; MiniStack sends `Binary` values empty | No change (fanferro reads both layouts) |
| S10 | FIFO: a duplicate publish returns the first message id; deliveries to FIFO queues carry a `SequenceNumber` | MiniStack: no `SequenceNumber`; LocalStack: a new id, and duplicates reach standard queues | No change |
| S12 | Notifications of standard topics and subscription confirmations are signed (`SignatureVersion` 1, SHA1withRSA, unless the topic sets 2, SHA256withRSA) with a certificate served at `https://sns.<region>.amazonaws.com/SimpleNotificationService-<hash>.pem`. Notifications of FIFO topics are not (2026-12-23), whatever the topic's `SignatureVersion`: they have no `Signature`, `SignatureVersion` or `SigningCertURL`, on which AWS's documentation says nothing. Whether confirmations for FIFO topics are signed is not known | MiniStack writes `"Signature": "FAKE"` and a certificate URL that serves nothing; LocalStack signs with a certificate served from its own endpoint (`<endpoint>/_aws/sns/...`); memory (since #316) signs with a key it generates per process, always with `SignatureVersion` 2, and serves the certificate to its own clients only; it signed those of FIFO topics too | **Fixed** (#316): consumers verify signatures (`verify_sns_signatures`, on by default: turn it off for emulators); memory signs like AWS. Confirmed on AWS (2026-12-22): the probe's client verifies, and `sns.fanout` and `sns.size_limits` received the wrapped notifications of standard topics with version 1; so did `sns.signatures` with version 2 (2026-12-23). In 0.11.0 consumers refused every wrapped notification of a FIFO topic, "SNS message is not signed". **Fixed**: one without any part of a signature is unwrapped when its `TopicArn` is that of a FIFO topic, with `message.topic_verified` `False`, and memory does not sign them. Unsigned confirmations are still refused |
| S11 | SNS FIFO ids: `InvalidParameter` "Invalid parameter: The MessageGroupId parameter can only include alphanumeric and punctuation characters. 1 to 128 in length" (and the same for `MessageDeduplicationId`); `PublishBatch` refuses the whole call with it (second run) | memory (#151) uses another text and fails only the entries | **Fixed** (#159): memory uses the AWS text and refuses the call (fanferro refuses such ids before sending) |

### Policies and other accounts

The fifth and sixth run (both 2026-12-23) cover what one account can show, marked with their date. No recorded run has
the credentials of two accounts. For the rest the broker follows AWS's documentation ([subscribing across accounts](https://docs.aws.amazon.com/sns/latest/dg/sns-send-message-to-sqs-cross-account.html),
[dead-letter queues of subscriptions](https://docs.aws.amazon.com/sns/latest/dg/sns-dead-letter-queues.html),
[SNS](https://docs.aws.amazon.com/sns/latest/dg/sns-access-policy-language-api-permissions-reference.html) and
[SQS](https://docs.aws.amazon.com/AWSSimpleQueueService/latest/SQSDeveloperGuide/sqs-overview-of-managing-access.html)
permissions, [IAM's condition operators](https://docs.aws.amazon.com/IAM/latest/UserGuide/reference_policies_elements_condition_operators.html);
[ADR 0022](../adr/0022-the-memory-broker-enforces-resource-policies.md)). "Not documented" is what the
broker answers without a source: the stricter answer where there was a choice.

| # | AWS documents | Not documented | Emulators |
| --- | --- | --- | --- |
| X1 | SNS needs the queue policy's permission to deliver: its service principal (or `*`), under `aws:SourceArn` or `aws:SourceAccount`. For a topic of the queue's own account too: its guide to subscribing a queue has you add it. Conditions as IAM evaluates them (an ARN pattern component by component, so a short one matches nothing); time, region and the queue's account are in every request. Confirmed on 2026-12-23: AWS delivered under `aws:SourceArn` (also with a wildcard in `ArnEquals`), `aws:SourceAccount`, and `*` as the principal under `aws:SourceArn`, and did not under a short `ArnLike` pattern, `aws:SourceOwner`, or the topic's account as principal. ARN operators on `aws:SourceAccount` hold for no account id: SNS delivered neither under `ArnEquals` with the topic's account nor under `ArnNotEquals` with another's (sixth run); the broker let both through, and no longer does. Provisioning takes neither for a permission | `aws:SourceOwner` is absent from deliveries, and the caller's account in calls to a topic (its default policy needs it); an account named as principal does not stand for SNS (AWS [re:Post](https://repost.aws/knowledge-center/sns-and-sqs-cross-account-subscription) can be read as if it did); confirmed on 2026-12-23: no delivery under either; deliveries count as made over TLS (`aws:SecureTransport`) | MiniStack 1.6.4 checks with `AUTH=true` only (and takes `aws:SourceOwner`); by default it delivers whatever the policy says |
| X2 | A queue's owner may subscribe when the topic's policy allows `sns:Subscribe`; the subscription needs no confirmation and has `AuthenticateOnUnsubscribe` | The text of the refusal: IAM's general text, with `SNS:Subscribe` (SQS: `sqs:sendmessage`, in lower case; its [troubleshooting page](https://docs.aws.amazon.com/AWSSimpleQueueService/latest/SQSDeveloperGuide/troubleshooting-access-denied.html) also shows "Access to the resource ... is denied") | MiniStack checks the topic's policy with `AUTH=true` only; its text lacks the reason |
| X3 | A message that a policy refuses, or whose queue is gone, is not retried; it goes to the subscription's dead-letter queue, whose policy must allow the topic and which is in the subscription's account and Region, or is lost. For a FIFO topic it is a FIFO queue, for a standard topic a standard queue | The message there is as the subscription would have delivered it (raw or wrapped); the same happens to one the queue refuses (too many attributes, the AWS managed key; SNS delivers one that is too long, M14); the text that refuses one of the wrong kind; a queue that does not exist is accepted. Confirmed on 2026-12-23: a message whose queue is gone reaches it, whatever its `RedriveAllowPolicy` says, and another account's is refused with "Invalid parameter: Attributes Reason: RedrivePolicy: deadLetterTargetArn must belong to the same account as the subscription". Confirmed by the sixth run, which looked for longer than the fifth: a message that a policy does not allow, or denies, reaches it, raw or wrapped as the subscription delivers | MiniStack never dead-letters, and accepts another account's |
| X4 | Subscribed by anyone else, the queue gets a `SubscriptionConfirmation` (if its policy lets the topic send) and nothing until it is confirmed. The token is valid for two days, then SNS removes the subscription. `ListSubscriptionsByTopic` shows `PendingConfirmation` as its ARN; it cannot be unsubscribed | Subscribing again sends the request with the same token; confirming twice succeeds; the queue's owner subscribing confirms it, and its first subscriber stays its owner; the message group of the request on a FIFO queue; the text for a wrong token. Confirmed on 2026-12-23: `PendingConfirmation` as the ARN, that subscribing again succeeds, and "Invalid parameter: SubscriptionArn Reason: Cannot unsubscribe a subscription that is pending confirmation" | MiniStack confirms every SQS subscription at once |
| X5 | Only its owner and the topic's may remove a subscription made by the queue's owner. One confirmed without `AuthenticateOnUnsubscribe` may be removed by anyone; when that is not its owner, the queue gets an `UnsubscribeConfirmation`, whose token restores it. Removed by anyone but its owner, a subscription stays `Deleted` for 72 hours, in which its owner cannot subscribe the queue again ([re:Post](https://repost.aws/knowledge-center/sns-cross-account-subscription)) | Only the account that subscribed reads and changes a subscription's attributes (AWS re:Post says to read them from it); the text that refuses subscribing again; that the token of an `UnsubscribeConfirmation` lasts two days, and restores nothing when the queue was subscribed again since; no `UnsubscribeConfirmation` when the topic's owner removes a subscription that the queue's owner made (re:Post says that the queue gets one, the API reference that it does not) | MiniStack lets anyone |
| X6 | Other accounts use queues and topics as their policies allow, except for what those can never grant (`SetQueueAttributes`, `DeleteQueue`, tags...) | `GetQueueUrl` of a queue that does not allow it answers `AccessDenied` | MiniStack with `AUTH=true` |
| X7 | A `Policy` must be a valid policy document ([IAM's grammar](https://docs.aws.amazon.com/IAM/latest/UserGuide/reference_policies_grammar.html)) within the quotas of [SQS](https://docs.aws.amazon.com/AWSSimpleQueueService/latest/SQSDeveloperGuide/quotas-policies.html) (8,192 bytes, 20 statements, 50 principals, 10 conditions, 7 actions per statement) or [SNS](https://docs.aws.amazon.com/sns/latest/dg/sns-access-policy-language-api-permissions-reference.html) (30 KB, 100 statements, each with an id of its own, 200 principals, one resource, the topic) | Answered on 2026-12-23. SQS: "Invalid value for the parameter Policy." for what is no policy (`InvalidAttributeValue`), with "Reason: Missing required field Resource." for a statement with neither that nor a `Principal`; "21 statements were found in the submitted policy, max allowed is 20" (`InvalidParameterValue`); it counts conditions per statement, or takes more than 10 (11 statements with one each are accepted), and not the values of one: SQS takes 11, 21 and 100 topics under one `aws:SourceArn`, and SNS delivers for the last of each list. It delivered for all of 25 topics that fanferro subscribed to a queue, which one statement listed, and no longer for one removed from it ([ADR 0024](../adr/0024-one-statement-for-the-topics-of-a-queue.md)). `GetQueueAttributes` returns a policy in other text than was written; fanferro compares what it says. 8,192 bytes pass, spaces included, and 8,193 are "Submitted policy is over max allowed size." (`InvalidParameterValue`). A statement without a `Principal`, or without an `Action`, is accepted; one without an `Effect` is no policy. SNS (`InvalidParameter`): "Invalid parameter: Policy Error: null" for what is no policy, also a statement without a `Principal` or an `Effect`; after "Invalid parameter: Attributes Reason: ", "Policy statement must apply to a single resource!" without a `Resource`, "Policy statement must specify an action" without an `Action`, "Every policy statement must have a unique ID" for two of one id, and "Policy statement action out of service scope!" for `*`, `sns:*`, `sns:Unsubscribe`, an action SNS does not have and those of SQS. `*` as the resource is accepted. The broker took all of SNS's actions and `*`, and refused queue policies without a `Principal` or an `Action`: **Fixed**. Assumed: a statement without either allows and denies nothing; several resources get the text for none. Still not known: the texts for the other quotas, how principals are counted, and whether SNS also refuses patterns (`sns:Get*`) and its actions that are not among the [11 it documents](https://docs.aws.amazon.com/sns/latest/dg/sns-access-policy-language-api-permissions-reference.html#sns-valid-policy-actions) for topic policies (`sns:TagResource`), which the broker takes | MiniStack accepts any text |
| X8 | `aws:PrincipalArn` holds the ARN of the user, or of the [role](https://docs.aws.amazon.com/IAM/latest/UserGuide/reference_policies_condition-keys.html#condition-keys-principalarn), not of its session. Confirmed for an IAM user (sixth run), in conditions of a queue policy's `Deny`: the user's own ARN and `user/*` match it, the account's root ARN and `role/*` do not. As a `Principal`, the root ARN stands for the whole account, users included | For a role, no run has asked: the broker follows the documentation | Not compared |

fanferro's own changes that came of it: provisioning subscribes to a topic that allows `sns:Subscribe`
alone, reports a subscription that is not confirmed as drift instead of as missing, says what the other
account has to allow, and reads `ArnEquals` and `ArnLike` in queue policies as IAM does (wildcards in
both, component by component). It lists a queue's topics in one statement, since SQS refuses
more than 20 (ADR 0024), and says what to do when a policy would exceed the 8,192 bytes.

### S3 and payloads

| ID | Real AWS | Differences | Status |
| --- | --- | --- | --- |
| P1 | `HeadBucket` with credentials AWS does not know answers 403 without a body, like for a bucket of another account; `GetBucketLocation` answers `InvalidAccessKeyId` (403) for such credentials (second run). | emulators do not check credentials | **Fixed** (#154): after a 403 fanferro asks `GetBucketLocation`, whose error names unknown credentials, so provisioning no longer reports the bucket as found |
| P2 | A presigned URL of a missing object: 404 "Not Found" (`NoSuchKey`); an expired one: 403 `AccessDenied` | memory's text says "HTTP 404" instead of "HTTP 404 Not Found"; LocalStack does not expire URLs | **Fixed** (#150): memory uses the AWS status text |
| P3 | `CreateBucket` for an owned bucket outside `us-east-1`: 409 `BucketAlreadyOwnedByYou` | emulators succeed | No change (fanferro treats both as success) |
| P4 | S3's events write an object's key as it is when EventBridge delivers them, and URL-encoded, a space as `+`, in S3's own notifications (sixth run: spaces, `+`, `%20`, `ö`, punctuation) | memory sends no such events | No change: fanferro decodes only the latter |

### Provisioning

| ID | Real AWS | Differences | Status |
| --- | --- | --- | --- |
| R1 | In the third run, `client.provision()` (concurrent since #226) created a topic, 20 queues and their 20 subscriptions; one subscription (the `suffix` filter's, a filter AWS accepted in the earlier runs) failed, so it received nothing. The probe disabled logging, so the cause was not recorded. Four reruns of the scenario (`probe-aws-filters-*.json`, recording failed reports in `provisioning_failures`) created every subscription: the failure is intermittent | memory, emulators: every subscription is created | **Fixed** (#246): provisioning tries a resource again, up to 5 times in all, after a throttled or transient failure or a not-found answer for what it had just created or resolved, and emits `resource.retried` for each retry; the probe records the failed reports (`provisioning_failures`). The cause of the failure in the third run is still unknown: the suspects were SQS's eventual consistency right after `CreateQueue` (AWS asks to wait a second before using a new queue) and SNS throttling (`ListSubscriptionsByTopic` allows 30 calls a second), and the retries cover both. The fourth run created all 20 |
| R2 | `GetQueueAttributes` can answer with attributes from before a recent `SetQueueAttributes`, which AWS [says](https://docs.aws.amazon.com/AWSSimpleQueueService/latest/APIReference/API_SetQueueAttributes.html) can take up to 60 seconds to propagate. `provision.subscriptions` reported "allowed `<topic>` to send to `<queue>`" twice for each new subscription (2026-12-22): fanferro read the policy again after it had written it, and got the earlier one | memory, MiniStack: read what was written | **Fixed** (#425): provisioning merges what it wrote in the last two minutes into every policy it writes, so that a stale read drops no other topic's permission; `MemoryBroker.lag_queue_attributes()` answers with earlier attributes like SQS |

### Credentials

| ID | Real AWS | Differences | Status |
| --- | --- | --- | --- |
| C1 | Unknown credentials: `InvalidClientTokenId` (403) "The security token included in the request is invalid." from STS, SQS and SNS, `InvalidAccessKeyId` (403) from S3; fanferro reports access denied | emulators accept any credentials; memory has none | No change |

## The rule for `Number` values

AWS reads a number as a Java `BigDecimal`: an integer times a power of ten. Zeros in front do not
count, zeros at the end do. One rule fits every value the probes sent, on SQS and SNS (M1, M11, M12):

* the integer has at most 38 digits, or the "precision digits" error follows: `1E+40` passes, a 1 with
  40 zeros does not;
* the absolute value is from 10^-128 to below 10^126, or the "between 10^-128 and 10^126" error
  follows. A zero counts as its exponent says: `0E+40` and `0E-128` pass, `0E+126` and `0E-129` do not.

The fifth run (2026-12-23) settled what the earlier ones left open: `1.5E-128` passes, though it has 129
decimal places, and so do zeros with an exponent and numbers whose zeros in front take them past 38
written digits (`0.<127 zeros>1`).

The memory broker refuses by this rule. fanferro sends a number that passes as it is written, unless it
is written with more than 38 digits. Any other goes out in an equal form that passes: without the zeros
at its end, with an exponent when it would take more than 38 digits without one, a zero as `0`. SQS
returns `1E-128` with all its zeros, so a copy of a received message (requeued or dead-lettered) would
otherwise grow by 124 bytes. A number without a form that passes is refused before the network.

## Questions the second run answered

* **O1** A FIFO queue refuses a visibility change for a released message with its latest handle:
  the handle has expired (M6).
* **O2** Every SNS topic operation answers "Invalid parameter: TopicArn" for an ARN of another
  region (S3).
* **O3** On a standard queue, a visibility change with an earlier handle applies to the message, and
  one on a released message hides it again (M2, M6).
* **O4** SQS normalises `Number` values as the broker does; it refuses values with more than 38
  significant digits (M1, M11).
* **O5** S3 answers `GetBucketLocation` with unknown credentials with `InvalidAccessKeyId` (P1).
* **O6** A message an aborted long poll took comes back with a receive count of 2 (M10).
* **O7** The default `Policy` and `EffectiveDeliveryPolicy` are what the broker reports;
  `SubscriptionPrincipal` is the subscriber's IAM ARN; SNS refuses invalid FIFO ids with its own
  text (S2, S11).

None of the first run's questions is still open; the findings they led to are in the tables above.

## Questions for the next run

These scenarios ask real AWS what no recorded run has answered:

```bash
uv run python scripts/probe_backends.py run --target aws --region eu-north-1 --jobs 6 \
  --only '^sns\.(subjects|queue_policies|topic_lists|source_account)$' --only '^sqs\.receive_attempts$' \
  --only '^redrive\.allow_policy_source_removed$'
```

| Scenario | Question |
| --- | --- |
| `sns.subjects` | What does SNS take as a message's `Subject`? AWS [documents](https://docs.aws.amazon.com/sns/latest/api/API_Publish.html) ASCII text without line breaks or control characters, that begins with a letter, number or punctuation mark and has less than 100 characters. fanferro sends `sns_subject` unchecked, and the memory broker takes every one |
| `sqs.receive_attempts` | What does a FIFO receive answer whose `ReceiveRequestAttemptId` was used before, once the visibility timeout of its message passed, or the message was deleted, released or extended? fanferro repeats a receive whose answer was lost with the same id (#524) |
| `redrive.allow_policy_source_removed` | Does SQS stop moving messages to a dead-letter queue whose `byQueue` list loses their queue, as it does under `denyAll` (Q11), and move them once it is listed again? The memory broker assumes so |
| `sns.queue_policies` | Does a queue policy's statement without `Principal` or `Action`, which SQS accepts, allow or deny anything (X7)? Which of SNS's actions may a topic's policy name? Does SNS deliver a message longer than the queue's maximum wrapped too (M14)? |
| `sns.topic_lists` | In what does the policy differ that SQS returns from the one written: only its text, or the order of its keys, its topics, its actions or its statements too (X7)? Provisioning takes each of these for the same policy |
| `sns.source_account` | Does a queue policy's condition on `aws:SourceAccount` match an account id written as a number? It takes an account whose id does not begin with a zero, as the one of the sixth run does: no JSON number begins with one. Provisioning assumes that such statements may not allow the topic, and adds its own (#488) |
| `sqs.principal_arn` | In a queue policy's condition on `aws:PrincipalArn`, does the key hold the ARN of a role rather than that of its session (X8)? Only the credentials of a role can ask, and AWS documents that it does, so it needs no run of its own |
| none yet | Does SNS sign the confirmation it sends to a queue of another account for a FIFO topic (S12)? It takes two accounts. fanferro refuses one that is not signed, so `auto_confirm_subscriptions` would not confirm it |

## Emulator differences fanferro's tests must not rely on

MiniStack, used by fanferro's end-to-end tests, differs (as recorded with 1.5.27) from AWS in: queue attribute and
name validation (Q1-Q5), `SqsManagedSseEnabled`, `QueueDeletedRecently` and the purge limit, receipt
handles of earlier receives (M2-M4), visibility limits (M7), `Number` normalisation (M1), FIFO id
validation (M8), SNS validation (S1, S4, S5), numeric filters on `String`
attributes (S6), X-Ray headers through SNS, empty `Binary` values in notifications (S9), no
`SequenceNumber` on SNS FIFO deliveries (S10), SNS signatures (S12), KMS-encrypted subscribers (S8),
queue and topic policies unless it runs with `AUTH=true`, confirmations and dead-letter queues of
subscriptions (X1-X7), credentials (C1), the range and precision of `Number` values (M11, M12), the counts of
SQS's own redrive (M15), the limit of messages in flight (M16), topics of another region (S3), the limits of attributes and of topic batches
(M13, M14), message counts and queue attributes, which are current (M17, R2), `CreateBucket` for an owned bucket (P3), and a
dead-letter queue's `RedriveAllowPolicy` (Q11). It also ignores `ReceiveRequestAttemptId` (seen with 1.6.4).
A test of such behaviour runs on the in-memory broker only, with a comment naming the finding.

MiniStack 1.6.4 (the version in `uv.lock`; [2026-12-22](2026-12-22/)) differs from the earlier recorded
runs, apart from fanferro's own changes and new scenarios, in this: the missing-queue (Q9) and
unsubscribed-subscription texts and two SNS error codes (`InvalidParameter`) are now AWS's, and
subscribing again with other attributes is refused (S4). 1.6.2 already answered so.

LocalStack (2026.x) differs in: queue attribute ranges (Q1), FIFO throughput attributes (Q3), the
other dead-letter queue type (Q4), `QueueDeletedRecently` and the purge limit, FIFO receipt handles
(M3), visibility limits (M7), `Number` normalisation, presigned URL expiry (P2), `wildcard` filters
(S5), numeric filters on `String` attributes and exact numbers (S6), FIFO duplicates (S10), SNS
signing certificates (S12), topic attributes (S1), KMS-encrypted subscribers and credentials.
