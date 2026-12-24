# 0027: prepare() refuses what its own client would not send

Status: Accepted

## Context

An application stores what `prepare()` returns in its transaction and tells its user that all is well. `prepare()`
checked attributes only: a message over the size limit was stored, refused at the relay and given up (#510). The
relay's client may differ from the one that prepares: it may have a bucket for large payloads, or another one.

## Decision

* `prepare()` refuses what `publish()` of the same client would refuse before it calls AWS, with the same
  error. One function of the core (`Client::check`, `Transport::plan`) decides both, so that they cannot drift
  apart: size as sent, with base64, attributes and the pointer of an offloaded payload, `max_bytes`, attributes,
  group and deduplication ids, delay, subject on a queue. Each counts the trace context it adds itself: that of the
  span that `prepare()` runs in, not of one that `publish()` would open.
* The rule is the client's own, not the relay's: a client without `large_payloads=` refuses what a relay with
  a bucket could have sent. Both need the same settings anyway, and a refusal is seen at once, a row given up
  is not.
* What the client does not know passes: limits of a destination it did not look up, the length of a presigned
  URL, and whatever only AWS tells.
* Nothing is uploaded at `prepare()`: a transaction that rolls back would leave the object behind.

## Consequences

* A breaking change for an application whose relay alone has a bucket: give its client the same one.
* The destination's limit is the one stored with the message: raising it later does not help rows that wait.
* A payload whose pointer does not fit beside its attributes is refused before the upload, not after it.
