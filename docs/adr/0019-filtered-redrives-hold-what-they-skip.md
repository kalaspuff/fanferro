# 0019: Filtered redrives and deletes hold what they skip until they end

Status: Accepted

## Context

Operators need to redrive or delete some of the messages of a dead-letter queue, by type (#383). SQS
cannot select messages: a run has to receive every one, and decide what becomes of those it does not
want. Released at once, a skipped message comes back in the next receive, so the run sees the same
messages again, may never see the others, and cannot tell when it is done. Held, it is hidden from
everyone else, counts towards the 120,000 messages SQS allows in flight, and must be released
whatever happens to the run.

## Decision

* Every message received is held hidden until the run ends, with its visibility extended at half of
  its visibility timeout (which grows with the number held, so that extending them all keeps to about 50
  calls a second), and released in one place, after success, `limit`, an error or cancellation. A process
  that dies leaves it to the visibility timeout. A message whose visibility lapsed is not released, and
  a release that may have been applied is not sent again: another consumer may have the message. Those
  that may still be hidden are reported (`unreleased`).
* A run is a task of the client (`Client::detached`), not of its caller: dropping the caller's future
  cancels a token, on which the run finishes the send and delete of its current batch (so it leaves no
  copy) and a receive in progress (which would hide messages if aborted, ADR 0007), then releases,
  without acting on what that receive brought. `client.close()` stops every run this way and waits, bounded;
  a run that still has a caller raises.
* A run stops with an error at 100,000 held messages. Beyond SQS's limit a long poll returns nothing, which
  looks like the end of the queue.
* Consumers and other runs hold messages too, so a run, with a filter or without, reads the queue's
  counts once a receive returns nothing. It stops with a retryable error, and counts what is still visible as
  `unreached`, when messages are visible and as many as SQS allows are in flight (#427): nine tenths of
  the limit on a standard queue, where it is approximate, all of it on a FIFO queue, whose visible messages may
  also be behind others of their group. A run on a FIFO queue within a tenth of the limit cannot tell the two
  apart: it ends without an error, and `unreached` counts what is still visible. A queue well above the limit has a raised quota, and is not taken for one at it. When the counts cannot be read, a long poll's empty answer counts as
  the end of the queue, as before, and `OverLimit` as an error. A visible count alone does not stop a run on a standard queue:
  it lags behind the messages just moved, and new messages arrive.
* On a FIFO queue `unreached` is an estimate from counts that lag: a run on AWS that had moved 2 of 12 messages and
  held 8 was told that 12 were visible (docs/parity M17). At its end a run waits for up to 10 seconds until SQS counts
  exactly the messages it holds as in flight, then takes off those still missing there. It does not take off those it
  moved or deleted, which SQS may have counted out or not, and says `None` rather than 0 when nothing is left of counts
  known to be out of date: too high a number has whoever runs it look again, too low a one hides messages.
  A run that holds nothing takes visible messages for out of reach when others are in flight (a consumer, or a run
  that was killed, has the front of their groups), once the counts have held still for 10 seconds: those from the
  middle of a complete run look the same.
* FIFO order wins over completeness. SQS hides the rest of a group behind a held message, so a message
  behind one that stays is not moved to a FIFO queue, and the result counts what was out of reach
  (`unreached`). A call to a FIFO queue carries one message of each group, since SQS can fail an entry and
  store a later one; a queue with one group is moved at one message per call.
  Deleting a message, or moving it to a standard queue, breaks no order.
* Filters are refused on queues with a redrive policy: the receive could push a skipped message out.
* The type is read in the core: from `fanferro.dead-letter`, then the built-in envelopes, then the
  `fanferro.type` attribute. Custom envelopes are Python code that the core does not call; their type is in
  the dead-letter metadata. Without it, a message that none of the envelopes before the first custom one claims has
  no type, even when a later built-in envelope or the attribute has one: the custom envelope may read another. A message whose type cannot be read never matches, so that nothing is deleted
  by guess.
* `Queue.delete_messages()` needs a filter; the command line needs `--yes` as well.

## Consequences

* Skipped messages keep their id, content and sent time, but their receive count goes up and they are
  hidden while the run lasts.
* One run handles a queue with up to 100,000 messages that stay. A larger one needs those in front moved first.
* A FIFO dead-letter queue may take several runs, or a decision on the messages in front.
