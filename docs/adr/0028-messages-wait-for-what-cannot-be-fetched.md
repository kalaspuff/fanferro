# 0028: Messages wait in the consumer for what cannot be fetched

Status: Accepted

## Context

A message may need something from elsewhere before a handler can see it: its payload from S3, the certificate of its
SNS signature. While S3 answered `AccessDenied` (a policy somebody broke) or a disabled KMS key, every large message
went to the dead-letter queue at its first receive, and after 12 seconds while S3 was down or unreachable. A
certificate that could not be fetched released the message, for longer each time, which used up `maxReceiveCount` in
under eight minutes.

SQS offers one way to give a message back, and it counts: a queue with `maxReceiveCount=5` bears five receives, however
long the pauses are, and a pause that would outlast an outage of hours delays every message after a short one.

## Decision

* The consumer keeps the message. Its heartbeats go on, and what it lacks is asked for again. Payloads and
  certificates go through the same code (`consumer/hold.rs`).
* What was asked is remembered for each source, a bucket or a host. After five fetches in a row without an answer it is
  out: one message asks at a time, 30 s apart in the end, and the others wait for its answer. A source that is out is
  not flooded, and one answer releases all. A refusal is an answer, and may be about one object, a prefix or a key:
  refused messages ask on their own, so that readable ones never wait behind them.
* A held message gives its in-flight permit back, as messages that need nothing of the source must go on. Permits are
  taken one at a time, before a fetch or a handover, and never kept while waiting, so that whoever has what it needs
  gets one. Instead, nothing is received while 1,000 messages wait, which bounds memory (what waits keeps no payload)
  and heartbeat calls (100 in each interval).
* What only an outage can bring about is told from what a sender can. Whoever may send to the queue writes the pointer:
  to an object that is not there, which S3 calls denied when the caller may not list the bucket, to a URL signed for next
  year, or to a host that never was. No answer from a bucket that the application's settings name, from a host that
  answered before or from the SNS endpoint of the client's region is an outage, and so are errors of S3's servers and of a
  bucket's KMS key. These are waited for.
* Everything else is in doubt: a refusal, or the silence of a place that never answered. A wrong policy looks the same, so
  such a message is held, but for an hour at most, and is then handed over with its error, which names both causes. The
  event tells of the policy at once, an hour is time to mend it, and the dead-letter queue keeps the messages for a
  redrive after that. The messages of a FIFO group share the hour. At most 1,000 messages in doubt wait, beside the others:
  the oldest make room for new ones, so receiving never stops for them, and they don't make the consumer unready. A
  crafted message, or thousands, thus cost others an hour at most, and only in the same group.
* A message that is refused five times in five minutes or more while others get what they ask for is handed over then. A
  failure without an answer never counts for that: S3 that fails most calls for an hour fails some messages five times in
  a row.
* What fails is charged to the place that was asked, not to another one that the same pointer names: a crafted URL
  beside the name of a real bucket would mark that as out for all.
* It ends: at three quarters of the queue's retention, after which SQS would delete the message, it is handed over
  with its error. At three quarters of the longest lease (9 of 12 hours) it goes back to SQS, so that its handler has
  time left.
* The messages of a FIFO group that were received together are handed over one by one, each once the one before it is
  deleted. When one goes back to the queue, so do those behind it: held, they would keep SQS from delivering it again.
  The engine counts such receives (`Delivery.hand_backs`), so that they are no attempts of a message in the same process.
* What waited is handed over at the `rate_limit`, and not while the consumer is paused.
* No option. An application that wants a denied payload in its dead-letter queue at once has no reason that holds
  while a policy is broken.

## Consequences

* A breaking change: messages whose payload may not be read show up in the dead-letter queue after an hour, not within
  seconds. `payload.unavailable` and `consumer.health()` say so at once.
* A FIFO group waits behind such a message, for the same hour.
* A consumer that reads by URL only and starts during an outage waits for an hour, as no host answered it yet.
* A held message takes a permit before each fetch. Where `max_in_flight` is no more than what the receive loops ask
  for, an idle long poll has them all, so on a quiet queue it waits for the end of the poll (20 s).
* A consumer may have 2,000 messages more in flight than `concurrency + prefetch`, half of them in doubt. A stop releases them at once.
* Every 9 hours cost a receive: with `maxReceiveCount=5` an outage may last about two days.
* AWS Lambda and consumers without heartbeats cannot hold a message: it goes back to SQS, for 30 s to 30 minutes.
