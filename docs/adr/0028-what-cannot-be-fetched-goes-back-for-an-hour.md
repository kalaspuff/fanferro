# 0028: A message whose payload or certificate cannot be fetched goes back to its queue for about an hour

Status: Accepted

## Context

A consumer fetches the payload of a large message from S3, and the certificate of an SNS signature from SNS. An outage
of either cost good messages: access that was denied, or a disabled KMS key, dead-lettered every large message at its
first try, a server error did so after 12 seconds (the retry policy's five attempts), and a certificate that could not
be fetched used up the attempts in 7.5 minutes. The handler never saw them.

S3 that is silent did more: a fetch takes some 50 seconds to give up and holds a place in flight. With 2 to 50 % of the messages
in S3, those that need nothing of it went from over 1,000 a second to 0.2 to 2 a second.

## Decision

* `Delivery::unfetched()` says that a fetch failed for a reason that may pass: no answer, an error of the server,
  throttling, denied access, KMS. Gone for good are `NoSuchKey`, an expired URL, a pointer that S3 could never serve and
  damaged content: those fail to decode, as before.
* Such a message goes back to its queue for 10 s, 80 s, 11 minutes and 45 minutes, by its attempt. That is an attempt like
  any other: with the defaults of `max_attempts` and `maxReceiveCount`, five, it lasts for about an hour, and a blip
  of seconds costs seconds. The rule is the same for standard and FIFO queues, without heartbeats and in AWS Lambda,
  where a fetch also fails when the invocation's time runs out;
  on a FIFO queue the group waits as it does behind a handler that failed.
* After its last attempt `on_exhausted` applies, not `on_decode_error`, with the error of the fetch in the dead-letter
  details. `"discard"` counts as `"dead_letter"` here: nobody has read the message.
* `payload.unavailable` and `sns.certificate_unavailable` tell of it once a minute at most (certificates: once for the
  queue's region and once for others), and `consumer.health()` has
  the figures. Payloads do not make a consumer unready: whoever may send to its queue can name an object that S3 denies.
  Nor do certificates of another region than the queue's, as the message names the region (#557); those of its own do,
  which stops a rollout into a subnet without a way out to SNS.
* The same goes for what else a message needs before its handler runs: an idempotency store that fails to claim it (which
  used up the attempts in 12 seconds), and a codec that cannot reach its schema registry (dead-lettered at once), which says so with a
  network error or `retryable = True`. These go back as a copy with `strategy="requeue"` (but for a message with SQS's id in its key while the store is out), as the queue's `maxReceiveCount`
  may then be lower than `max_attempts`; so do payloads and certificates where it is. Messages that wait are in flight, of which SQS allows 120,000 per queue: past that
  the rest stay in the queue until some return.
* A source (a bucket, the host of a URL, the SNS endpoint) that gave no answer three times in a row, after five
  seconds or more each, is asked once in 15 seconds. The messages that need it meanwhile go back for five minutes, as those whose claim another
  worker holds do: on standard queues as a copy, so that this is neither an attempt nor a receive. With that, all
  the messages without a payload were handled in 50 to 100 seconds, where 0.2 to 2 a second were before, and a backlog does not
  use up its attempts faster than S3 can be asked.

## Alternatives

* **Hold the messages in the consumer** until the source answers, with heartbeats (PR #537). It would have brought outages of
  more than about an hour, up to days, without a redrive, and messages that go on the second S3 is back. It took over 1,000
  lines: limits for the messages held, FIFO groups held together, hand-backs before the 12 hours of a lease and before
  the retention period end, and one rule after another to tell an outage from a message that a sender made up to
  block the consumer. The queue holds messages already, and a made-up message then costs what any that fails does.
* **The retry policy's own delays.** They are made for handlers: five attempts last 12 seconds.

## Consequences

* A breaking change: a large message that S3 denies reaches the dead-letter queue after about an hour, not at once. Alarm on
  `payload.unavailable`, which comes with the first.
* An outage of more than about an hour still fills the dead-letter queue; `redrive()` brings the messages back. A higher
  `max_attempts` and `maxReceiveCount` add 45 minutes for each attempt.
* After an outage a message may come back up to 45 minutes late, and with it its FIFO group.
* On FIFO queues SQS counts the receives of messages whose source was not asked, and it needs a visibility timeout above the
  time that a fetch takes (some 50 seconds) where there are no heartbeats: else SQS counts more of them.
* Attempts used up here are gone for the handler: one that fails after an outage may have none left.
* Consumers need `s3:ListBucket`. Without it S3 denies access to an object that does not exist, so its message waits
  for an hour.
