# 0021: Outbox claims are leases, and a check holds stores to it

Status: Accepted

## Context

An outbox store is written by the application, on its database, and `OutboxStore` left open what a claim
is worth. The store the patterns guide showed for PostgreSQL claimed with `FOR UPDATE SKIP LOCKED` in a
transaction that ended with the call, so nothing was held while the relay published: two relays sent the same
records, and the later records of a FIFO group before the earlier ones (#398). A store that marks rows as
claimed instead has the opposite fault: the rows of a relay that died are never published. Such stores
pass the tests people write for them, which run one relay.

## Decision

* A claim is a lease: it holds after `claim_batch` returns, ends when the record is marked or released, and
  otherwise ends by itself. `InMemoryOutbox` claims end too, after 60 seconds by default (before, they
  lasted until released), and so do those of `SqliteOutbox`.
* A claim covers the FIFO group: while one relay holds a record of a group, no other claims from it. Claims
  are therefore taken one at a time (an advisory lock on PostgreSQL, `BEGIN IMMEDIATE` on SQLite).
* The rules are named, in the docstring of `OutboxStore`, and `fanferro.testing.check_outbox_store` checks
  a store against them on its real database: in turns, then with several relays of which one is cancelled
  and one dies. A failure names the rule.
* fanferro ships a store for SQLite, which needs no dependency. For other databases the guide shows the code
  and the check proves it: a store in the package would tie it to a driver and to a table layout.
* `release` stays optional and outside the protocol, so stores without it still type-check.

## Consequences

* A lease shorter than a round publishes records twice, and a late mark can end the claim of the relay that
  took over. 60 seconds is far more than a round of 50 records takes unless AWS throttles it for long.
* The records of a relay that died wait for the rest of its lease, and their FIFO groups with them.
* Taking claims one at a time costs a few milliseconds per round, not per record.
* Stores without a lease keep working with one relay, but fail the check.
* The check cannot see the order in which concurrent transactions commit: writers of one FIFO group must
  run one at a time, which the guide says.
