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
* `AccessDenied` and KMS errors are an outage, not a fault of the message. S3 says the same for one object with a key of
  its own, or for one that is gone when the caller may not list the bucket. What tells them apart is the source: a
  message that is refused five times in five minutes or more while others get what they ask for is handed over with its
  error. Alone, it waits. Failures without an answer never count: S3 that fails most calls for an hour fails some
  messages five times in a row.
* It ends: at three quarters of the queue's retention, after which SQS would delete the message, it is handed over
  with its error. At three quarters of the longest lease (9 of 12 hours) it goes back to SQS, so that its handler has
  time left.
* The messages of a FIFO group that were received together are handed over one by one, each once the one before it is
  deleted. When one goes back to the queue, so do those behind it: held, they would keep SQS from delivering it again.
  The engine counts such receives (`Delivery.hand_backs`), so that they are no attempts of a message in the same process.
* What waited is handed over at the `rate_limit`, and not while the consumer is paused.
* No option. An application that wants a denied payload in its dead-letter queue at once has no reason that holds in
  an outage.

## Consequences

* A breaking change: messages whose payload may not be read no longer show up in the dead-letter queue within seconds.
  `payload.unavailable`, `consumer.health()` and readiness say so instead. A single one on a quiet queue waits for days.
* A FIFO group waits behind such a message.
* A held message takes a permit before each fetch. Where `max_in_flight` is no more than what the receive loops ask
  for, an idle long poll has them all, so on a quiet queue it waits for the end of the poll (20 s).
* A consumer may have 1,000 messages more in flight than `concurrency + prefetch`. A stop releases them at once.
* Every 9 hours cost a receive: with `maxReceiveCount=5` an outage may last about two days.
* AWS Lambda and consumers without heartbeats cannot hold a message: it goes back to SQS, for 30 s to 30 minutes.
