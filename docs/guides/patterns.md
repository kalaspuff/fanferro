# Patterns

## Transactional outbox

Publishing directly after a database commit loses messages when the process dies in between;
publishing before the commit sends messages for changes that roll back. The outbox makes the
database the source of truth:

1. Encode the message before the transaction, `prepared = await topic.prepare(event)`, and insert
   `prepared.message_id`, `prepared.to_json()` and `prepared.fifo_group` into a table in the
   transaction. `prepare` looks the topic up once, then needs no network: an event that needs a value
   from the transaction (a new balance) can be prepared inside it once the client is provisioned. It refuses
   a message that could not be sent, such as one that is [too large](publishing.md#prepared-messages): tell the
   user then, since nothing is stored yet.
2. A relay publishes pending rows and marks them: create `OutboxRelay(client, store)`, and `client.run()`
   [runs it](#running-the-relay). The store is a small class on your database: use the one below for
   PostgreSQL, `SqliteOutbox` for SQLite, or write one and [check it](#checking-a-store).

### PostgreSQL

```sql
CREATE TABLE outbox (
    seq        bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,  -- the order: rows of one transaction share now()
    id         text NOT NULL UNIQUE,
    message    jsonb NOT NULL,
    fifo_group text,              -- prepared.fifo_group: NULL for standard destinations
    created_at timestamptz NOT NULL DEFAULT now(),
    attempts   int NOT NULL DEFAULT 0,
    claimed_until timestamptz,    -- the lease of the relay that publishes the row
    published_at timestamptz,
    abandoned_at timestamptz
);
CREATE INDEX outbox_pending ON outbox (seq) WHERE published_at IS NULL AND abandoned_at IS NULL;
CREATE INDEX outbox_claimed ON outbox (fifo_group) WHERE claimed_until IS NOT NULL;
```

```python
class MyPostgresOutbox:   # implements fanferro.outbox.OutboxStore (asyncpg)
    def __init__(self, pool: asyncpg.Pool, lease: float = 60) -> None:
        self.pool = pool
        self.lease = lease   # seconds: longer than a round takes, and how long the rows of a dead relay wait

    async def claim_batch(self, limit: int) -> list[OutboxRecord]:
        while True:
            async with self.pool.acquire() as connection, connection.transaction():
                # One claim at a time: two at once would both find a FIFO group free.
                await connection.execute("SELECT pg_advisory_xact_lock(hashtext('outbox'))")
                rows = await connection.fetch(
                    """
                    UPDATE outbox SET claimed_until = statement_timestamp() + $2 * interval '1 second'
                    WHERE seq IN (
                        SELECT seq FROM outbox AS pending
                        WHERE published_at IS NULL AND abandoned_at IS NULL
                          AND (claimed_until IS NULL OR claimed_until <= statement_timestamp())
                          AND (fifo_group IS NULL OR NOT EXISTS (
                              SELECT FROM outbox AS held
                              WHERE held.fifo_group = pending.fifo_group AND held.claimed_until > statement_timestamp()))
                        ORDER BY seq LIMIT $1)
                    RETURNING seq, id, message, attempts, fifo_group
                    """, limit, self.lease)
            records: list[OutboxRecord] = []
            waiting: set[str] = set()   # FIFO groups behind a row that cannot be read
            for row in sorted(rows, key=lambda row: row["seq"]):   # RETURNING keeps no order
                if row["fifo_group"] in waiting:
                    continue
                try:
                    message = PreparedMessage.from_json(row["message"])
                except ValueError:   # the others go out; its claim, and those behind it, run out and it is tried again
                    logger.exception("outbox row %s cannot be read", row["id"])
                    if row["fifo_group"] is not None:
                        waiting.add(row["fifo_group"])
                else:
                    records.append(OutboxRecord(row["id"], message, row["attempts"]))
            if records or not rows:
                return records   # else none could be read: look behind them at once

    async def mark_published(self, ids: Sequence[str]) -> None:
        await self.pool.execute(
            "UPDATE outbox SET published_at = now(), claimed_until = NULL WHERE id = ANY($1)", list(ids))

    async def mark_failed(self, record: OutboxRecord, error: BaseException) -> None:
        await self.pool.execute(
            "UPDATE outbox SET attempts = attempts + 1, claimed_until = NULL WHERE id = $1", record.id)

    async def mark_abandoned(self, record: OutboxRecord, error: BaseException) -> None:
        await self.pool.execute(
            "UPDATE outbox SET attempts = attempts + 1, claimed_until = NULL, abandoned_at = now() WHERE id = $1",
            record.id)

    async def release(self, records: Sequence[OutboxRecord]) -> None:
        await self.pool.execute(
            "UPDATE outbox SET claimed_until = NULL WHERE id = ANY($1)", [record.id for record in records])
```

`FOR UPDATE SKIP LOCKED` is not enough here. Its locks end with the transaction of the claim, before
the relay publishes anything, and it lets a second relay take the later rows of a FIFO group while
the first still sends the earlier ones. The lease in `claimed_until` outlasts the call and runs
out by itself when a relay dies; the advisory lock takes claims one at a time, each a few
milliseconds. Delete published rows from time to time (`published_at < now() - interval '7 days'`).

A row whose message `PreparedMessage.from_json` cannot read (it raises `ValueError`) must not stop the
others. During a deployment, it may be one that a newer version of fanferro stored and the relay of
that version can read, so it stays pending. Its claim is kept until the lease ends, so that such rows do
not hide those behind them, and the rows behind it in its FIFO group wait. A row before it in that group
that fails is tried again once per lease rather than after `poll_interval`. `SqliteOutbox` does the
same. Alert on that log: a row that is damaged is never published.

`seq` is handed out by the `INSERT`, not by the commit. When two transactions add events of one FIFO
group at the same time, the relay may see and send the later number first. Let them run one at a
time: lock the row the events are about (`SELECT ... FOR UPDATE`, or the `UPDATE` itself) before
the insert. SQLite has one writer at a time anyway.

A table you have already works too. The store needs a number that orders the rows, the message as
JSON, its FIFO group, the attempts, when the claim ends, and whether the row is published or given
up. `OutboxRecord.id` is a text of your choice that finds the row again (`str(row["id"])` for a
`bigint`, `int(...)` on the way back): `mark_published(ids)` gets these, not message ids. Sort by the
number, not by that text, where `"10"` comes before `"9"`.

### SQLite

`fanferro.outbox.SqliteOutbox` is a complete store in a table of your database, for any number of
relays, in one process or several. `add` uses your connection, inside your transaction; the
relay's side has connections of its own and runs in threads:

```python
outbox = fanferro.outbox.SqliteOutbox("shop.db")
await outbox.create_table()   # or outbox.schema in your migrations

prepared = await orders.prepare(OrderPlaced(order_id="o-1"))
with contextlib.closing(sqlite3.connect("shop.db")) as connection, connection:   # one transaction
    connection.execute("INSERT INTO orders (id) VALUES (?)", ("o-1",))
    outbox.add(connection, prepared)
```

Prepare before the transaction, not inside it: another writer would wait for the topic lookup.
Published rows are deleted; rows given up stay with `abandoned = 1` and their last `error`. The rows that a relay
held when it was killed wait until their claims end, `SqliteOutbox(lease=60)` seconds later. WAL mode (`PRAGMA
journal_mode=WAL`, once per database) lets readers and the writer go on beside each other.

A call waits up to `timeout=30` seconds for another writer. At shutdown that adds up with the round in progress
(`round_timeout`): on a locked database, marking, releasing and marking again wait one after the other (however many records failed). If writers of
yours hold the database for long, choose both so that `round_timeout` and three times `timeout` fit into the
[grace period](deployment.md#graceful-shutdown), or twice that where the client has consumers as well, since the relay does one more
round after them: a relay that is killed publishes again what it had not marked.

### Running the relay

The relay can be a process of its own. This is all of it: it stops on SIGTERM, goes on after outages of
AWS and the database by itself, and answers the probes of your orchestrator:

```python
import asyncio
import logging

import fanferro


async def main() -> None:
    client = fanferro.Client(auto_provision=False)     # so that it starts when AWS is away
    outbox = fanferro.outbox.SqliteOutbox("shop.db")   # or MyPostgresOutbox(pool)
    fanferro.outbox.OutboxRelay(client, outbox)        # belongs to the client from now on
    async with fanferro.health.serve(client, port=8080), client:
        await client.run()


logging.basicConfig(level=logging.INFO)
asyncio.run(main())
```

With PostgreSQL, let the pool open its connections when they are needed, or the process ends when the database is
away as it starts, and give calls a limit, or a database that hangs holds up the relay:

```python
async def relay_from_postgres(url: str) -> None:
    client = fanferro.Client(auto_provision=False)
    async with asyncpg.create_pool(url, min_size=0, command_timeout=30) as pool:
        fanferro.outbox.OutboxRelay(client, MyPostgresOutbox(pool))
        async with fanferro.health.serve(client, port=8080), client:
            await client.run()
```

Leave the table to your migrations or to the application. A relay that is up first is not ready until the table
exists, and one that starts while the database is locked waits for it; `create_table()` here would end it.

The relay needs no topics or queues declared: a row holds the ARN or URL of its destination. It needs the
region, credentials that may publish there, and the application's `large_payloads=`, `bucket_prefix=`,
`topic_prefix=` and `queue_prefix=`, since a large payload is uploaded when the row is published. The simplest is
one function of yours that builds the client for both, with `auto_provision=False` for the relay: else it looks up
topics and buckets as it starts, and the process ends if AWS is away. `prepare` raises
`MessageTooLargeError` for a message over the [size limits](publishing.md#size-limits) when the application's
client has no `large_payloads=`, whatever the relay has, before anything is stored. One that the application may
offload and the relay may not is refused as it is published, and given up: give both the same bucket.

Only a topic or queue with a `large_payloads=` of its own must be declared on the relay's client as well.

In a process that consumes too, create the relay with the client of the consumers: the same `client.run()` runs
both. On SIGTERM the consumers drain first; then the relay ends its round, makes one more for what their last
handlers added (up to `batch_size` rows, the rest waits for the next relay), and marks what it published. So it does
when you stop the consumers yourself first and then call `client.stop()` or `client.close()`; `relay.stop()` ends it after
the round in progress, and what was added since waits for the next relay.

A web application that has to start while AWS is out takes `Provisioning.assume()` and `account_id=` (see
[provisioning](provisioning.md)), and `large_payloads=` without `create_bucket=True`: then neither the start nor
`prepare` needs a call. It may run the relay itself, in a task, since the
web server has the signals:

```python
fanferro.outbox.OutboxRelay(client, outbox)

@contextlib.asynccontextmanager
async def lifespan(app: object) -> AsyncGenerator[None]:   # of FastAPI, Starlette, ...
    async with client:
        running = asyncio.create_task(client.run(install_signal_handlers=False))
        try:
            yield
        finally:
            client.stop()
            await running
```

`client.stop()` also ends a run whose task has not begun yet, as when the server is stopped while it starts.

Give `client.run()` no targets here: `client.run(consumer)` runs that consumer alone, and nothing publishes what the
outbox holds.

Its probes must not depend on AWS, or the load balancer takes it out, or the orchestrator restarts it over and over, while it could
still take orders:

```python
health = client.health()
ready = health.connected                              # not that of consumers and relays
live = health.healthy(max_receive_gap=math.inf)       # not a queue that is gone or denied, which no restart brings back
health.not_ready()                                    # why messages wait: a metric of yours, with an alert
```

The third line matters: neither probe tells of a relay that nobody runs or that cannot publish.

Any number of relays may share a table. Don't restart a relay or watch it with code of your own: nothing that
AWS or the database does ends it, unless you ask for that with `OutboxRelay(max_store_failures=N)`; then
`client.run()` raises the store's error after that many failed rounds in a row, and a relay process ends. In the web
application above the health tells (not live), and the error comes with `await running`. `client.close()` waits for the
relay's last round, whoever runs it.

A relay that you stopped can run again, so it stays with the client, which is not
[ready](deployment.md#health-checks) meanwhile. When the consumers or other relays go on without it, remove it:

```python
relay.stop()
client.remove(relay)                     # out of client.relays, health and client.run(), once its round has ended
```

### What the relay does

**It publishes at least once.** A crash between publishing and marking publishes a row again, with the same
message id: FIFO destinations deduplicate it for five minutes. After that, and on standard ones, only
[idempotent consumers](#idempotent-consumer-inbox) do.

**It publishes soon.** Without rows to publish it looks for new ones every `OutboxRelay(poll_interval=1)` second, and
claims up to `batch_size=50` at once.

**It keeps the order of FIFO groups.** Their rows go out one by one, up to eight groups of a destination at
once, and a row that fails holds back the rest of its group. Rows for standard destinations go out in batches
of ten, up to eight at once per destination. Destinations are sent to at the same time. The store gets one
call at a time.

**A round ends in time**, after at most `OutboxRelay(round_timeout=30)` seconds, also when AWS or the database
does not answer. What was published is marked, and the rest released without counting an attempt; a message
that AWS accepted without an answer is sent again, as after any timeout.

* Keep `round_timeout` below the lease of the store: another relay takes over rows whose lease has ended.
* Make it longer than the upload of your largest payload takes: a row that needs more is never published (the
  log names it).
* The limit does not cover marking, nor a store that does not give up a call when it is cancelled
  (`SqliteOutbox` waits for its `timeout`). A database that hangs then holds up the relay until its driver
  gives up, so set a timeout there too (asyncpg: `command_timeout=30`). Only a relay that is to stop, or was
  cancelled, gives up marking by itself, [after 30 seconds](../reference/life-cycle.md#outbox-relay) or more.

**A row waits until it is published**, however long that takes. Throttling, timeouts, network errors, rounds
spent behind an earlier row of its group, and errors that would refuse any message (a missing permission,
expired credentials, a KMS key, a topic or queue that does not exist or is in another region, whatever S3 refuses, a
client that was created before a `fork()` or has no region) do not count as attempts. Rows of a destination that is
gone for good wait too: set `abandoned_at` (`abandoned = 1`) yourself.

**Only a row that is refused for what it is** (`prepare` refuses most of them before they are stored; one is left
when the relay has no `large_payloads=`, a limit is lower than `prepare` knew, or an earlier version of fanferro
stored it) is given up, after
`OutboxRelay(max_attempts=10)` such attempts, with `mark_abandoned`; its FIFO group then goes on with its next
row. Inspect given-up rows, and reset `abandoned_at` (`abandoned = 0` in a `SqliteOutbox`) to relay them again: a row
of a FIFO group then goes out after later ones of its group.

**A destination in trouble holds up no other.** One that accepted nothing when it was last tried is in trouble,
whatever the reason: it refuses every message, AWS throttles or fails, or there was no answer. Its rows then wait, and
the relay looks past up to 1,000 of them for those of other destinations. It is tried again with one row, after pauses that
double from `poll_interval` to 10 seconds; one row that is accepted ends the trouble. A row (or FIFO group) that gets no answer
while others of its destination do is treated as a destination of its own from then on, and so is a bucket that does not take large payloads.

* What waits goes out at most 10 seconds after the trouble ends (plus one `round_timeout` if a try without an answer is under way
  then), or twice as long as the last try took if that is longer and other destinations have rows: up to three `round_timeout`s
  where tries got no answer (four when another destination gives none then).
* Rows for destinations that work may wait 10 seconds as well, or one `round_timeout` while a try gets no answer.

**An error of the store ends no relay**, nor the round if it was about one row. The relay pauses for longer after
each round that fails, up to 10 seconds. Rows that were published but could not be marked are marked again after
`poll_interval`; if that fails too, they are published again when their lease ends, not before. So a row may be
marked published more than once.

**A relay that ends leaves no claims behind.** Stopped, it finishes its round. Cancelled, as `asyncio.run` does with
every task that is left, it marks what it published and releases the rest. A store may not know whether a claim that
was cancelled as it committed went through: then up to a batch of rows, and their FIFO groups, wait for the lease to
end. The PostgreSQL store above has that gap for the moment of its commit; `SqliteOutbox` waits for its transaction
and releases them. A store without the optional `release(records)` gets `mark_failed` for them instead, which counts
an attempt, and the claims of rows that wait for a destination in trouble run out with their lease: these rows may go
out that much later, and the relay looks past them more slowly, a batch further every `poll_interval`.

### Watching a relay

`relay.health()` tells whether the relay works. `client.health()` and the probes of
[`fanferro.health`](deployment.md#health-checks) include every relay created with the client, with the split of
consumers:

* **not live** (`problems()`): a round has waited for one answer for more than a minute (two with
  `SqliteOutbox`, which waits for other writers), which a restart ends. This is mostly a database that hangs while
  the relay marks what it published: it gives up a claim or a publish by itself after `round_timeout`.
* **not ready** (`not_ready()`): the relay does not run, its store fails, a destination refuses every message
  (`refusing`), or one has accepted nothing for a minute for another reason (`failing`; it takes up to two to
  tell when there is no answer). A restart does not help, so the relay stays live and goes on trying.

```python
health = relay.health()                  # fanferro.RelayHealth
health.not_ready()                       # e.g. ("outbox relay outbox cannot publish to orders: AccessDeniedError AccessDenied",)
health.oldest_pending_at                 # when the oldest row that the relay could not publish was prepared, or None
```

What needs you is also an event, with an entry in the log (`fanferro.outbox`): a destination that refuses every
message and its recovery, a store that fails, and a row given up.
[Observability](observability.md#outbox-relays) has their fields and the OpenTelemetry metrics. An outage that
passes by itself is none of them. It is a `publish.failed` event, once a minute at most for each destination and
error, and the relay is not ready after a minute of it. When AWS takes requests and does not answer them, the round ends at its
`round_timeout`: that is a warning in the log for each such round, and no event.

```python
@client.on("outbox.*")
async def alert(event: fanferro.Event) -> None:
    if event.kind != "outbox.destination_recovered":
        await page_on_call(event.message, event.fields)
```

Alert on readiness and on the age of the oldest row (`fanferro.outbox.oldest_pending_age`), which also tells of
single rows that go nowhere in a relay that is ready. The age needs nothing from the store: the message ids that
fanferro gives tell when they were made (a message with an id of your own counts from the `created_at` that the
store puts into `OutboxRecord`, or else from its latest claim). It knows the rows that the relay claims, which are
the oldest ones, but not those another relay holds or that cannot be read. To count every row, query the table.

A relay that ended stays in the health, not ready, until it or another of its `name` (`"outbox"` unless you give one)
runs, or until `client.remove(relay)`: name them when a client has several. One that you drive with `run_once()` yourself, as in tests, is not
part of it.

### Checking a store

A store that passes a test with one relay can still lose or reorder messages with two.
`fanferro.testing.check_outbox_store` runs a store of yours on its real database through the whole
contract, with several relays, one of which dies in the middle of a batch. It publishes
nothing, and takes about three times the lease you give it. Keep that at about 5 seconds: with a
shorter one, claims of a correct store may run out on a busy machine, such as a CI runner:

```python
async def test_outbox_store(pool: asyncpg.Pool) -> None:   # a test database, with an empty outbox
    async def add(message: PreparedMessage) -> None:       # as the application inserts it
        await pool.execute(
            "INSERT INTO outbox (id, message, fifo_group) VALUES ($1, $2, $3)",
            message.message_id, message.to_json(), message.fifo_group)

    await fanferro.testing.check_outbox_store(lambda: MyPostgresOutbox(pool, lease=5), add, lease=5)
```

A failure (`OutboxContractError`, an `AssertionError`) names the rule and what happened:

```text
the outbox store breaks the rule "one relay per FIFO group": relay 2 claimed a-2, a-3 while relay 1 held a-1 of the same group.
```

| Rule | What breaks it |
| --- | --- |
| messages come back unchanged | a message rebuilt from columns rather than `PreparedMessage.from_json(...)` |
| oldest first | ordering by a timestamp, by a number as text, by nothing (`UPDATE ... RETURNING`), or moving a failed row to the end |
| exclusive claims | `FOR UPDATE SKIP LOCKED` in a transaction that ends with `claim_batch`, no lock around the claim, a relay that gets its own claims again, or a `release` that ends the claims of other rows |
| one relay per FIFO group | no `fifo_group` condition, or one that two claims at once both pass |
| a busy group holds up no other | a `LIMIT` applied before that condition |
| an unreadable record stops no other | `PreparedMessage.from_json(...)` that raises out of `claim_batch`, or such a row skipped without a claim |
| claims end | a claim without an expiry: the rows of a relay that died are never published |
| published for good | a mark that only ends the claim |
| marking twice is harmless | an error, or a rollback, for an id that is marked already |
| failed attempts are released and counted | a `mark_failed` that leaves the lease running, or a claim that skips rows after some attempts (`WHERE attempts < 5`) |
| given up for good | an abandoned row that is claimed again, or still blocks its group |
| releases are not attempts | a `release` that does nothing, or counts an attempt |
| calls succeed | errors such as "database is locked" once several relays call the store |

The rules in full are in the docstring of `fanferro.outbox.OutboxStore`. Create the table anew for the
check: numbers sorted as text show only where they get another digit. Two claims that race show in
most runs, not in every one, and less often on a busy machine (`relays=6` finds more).

The check cannot see three things: records of one transaction that share a timestamp (order by a
sequence); transactions that add to one FIFO group at the same time ([above](#postgresql)); and a
lease shorter than a round, whose records another relay publishes too (a round ends after at most 30
seconds, the relay's `round_timeout`, and then marks what it published). When the first of the two relays then fails, gives up or releases a
record, the PostgreSQL store above ends the claim of the second as well, and a third may send a FIFO group
at the same time, so give that lease room. `SqliteOutbox` leaves a claim that another relay took over alone.

Runnable version: [`examples/transactional_outbox.py`](https://github.com/kalaspuff/fanferro/blob/main/examples/transactional_outbox.py).

## Idempotent consumer (inbox)

Make side effects and "I processed message X" one atomic step:

```python
@consumer.route(PaymentCaptured)
async def apply(message: fanferro.Message[PaymentCaptured]) -> None:
    async with db.transaction():
        inserted = await db.execute(
            "INSERT INTO processed_messages (id) VALUES ($1) ON CONFLICT DO NOTHING",
            f"{message.queue}:{message.id}")
        if inserted == "INSERT 0 0":
            return                                  # duplicate: already applied
        await db.execute("UPDATE balances SET ...")
```

The queue belongs in the key: the copies of one topic message in several queues have the same id, and consumers that share the table
would take each other's for duplicates.

Up to and including 0.14, this recipe inserted `message.id` alone. If you copied it then and only one queue uses the table, it is still right:
leave it as it is. To add the queue to the key, so that other queues can share the table, you have to deal with the old rows, which the
new code does not find: a message applied before the switch would be applied again if it came once more. The column must hold the longer
key (`text`, not `uuid`). For a while, insert both keys:

```python
async def apply_once(message: fanferro.Message[PaymentCaptured]) -> None:
    async with db.transaction():
        inserted = await db.execute(
            "INSERT INTO processed_messages (id) VALUES ($1), ($2) ON CONFLICT DO NOTHING",
            message.id, f"{message.queue}:{message.id}")
        if inserted != "INSERT 0 2":
            return                                  # already applied, by the old code or the new
        await db.execute("UPDATE balances SET ...")
```

The old code may run beside this, as in a rolling deployment: it finds the row it looks for. Once the last process with the old code
has been gone for as long as a message may come back, insert the new key alone: that is the queue's retention period (4 days by
default), and longer if you redrive dead letters later. Until then, another queue may use the table only with code that inserts the new
key alone: with this code or the old one, its copy of a topic message would be taken for a duplicate, and be lost.

Or do it at once, instead of that: stop all consumers, rewrite the rows, and start the code that inserts the new key alone.

```sql
UPDATE processed_messages SET id = 'orders:' || id;  -- the queue's name, as in message.queue
```

If several queues share a table with old rows already, a row does not say whose message it was. Give the new code a table of its own then, and switch
once nothing can come back: stop the publishers, let the outbox relays finish, redrive or delete the dead letters, and let the old
consumers empty the queues. Until that is done, the old code goes on losing messages if these queues get copies from the same topic.

For handlers whose effects are not in your database, `fanferro.idempotency.IdempotencyMiddleware`
claims the message id in a store (as the key `"<queue>:<message id>"` by default, `key=` to change
it; ids longer than 200 characters, which senders may choose, are hashed into `sha256:<hex>`;
implement `IdempotencyStore` on Redis/DynamoDB; `claim` may return a `Claim` or its string value)
and skips completed ids (`message.duplicate`). A message
whose id another worker holds is postponed by `retry_delay` (30 s) until that claim is completed
or released, or expires after `lock_ttl` (15 minutes; a worker that crashed holds it that long).
Postponements are not processing attempts, so they never use up `RetryPolicy.max_attempts`: on
standard queues the message is sent back as a copy that keeps its attempt number (which also resets
SQS's receive count) and its `message.id`; on FIFO queues, for messages whose key is made of SQS's id where a copy has another
(`message.sqs_message_id`, or the default key of what SNS delivers without raw delivery and without a publisher's id), and where SQS takes no copy (the message is larger than its queue's `MaximumMessageSize` or has no
attribute to spare, or the consumer lacks `sqs:SendMessage` on the queue), its visibility changes, and only the consumer that postponed it
leaves its next receive out of the attempt count (another consumer process counts it), and SQS
counts every receive toward `max_receive_count`. So there the delay doubles with each receive, up to 15
minutes, and lasts `lock_ttl` once the next receive is another process's last attempt, so that a crashed worker's message is
tried again before SQS moves it; one whose worker crashed at its last attempt or the one before
[gets another](failure-handling.md#decision-order). While the store is out, messages
[go back for longer each time](failure-handling.md#when-a-store-or-a-registry-is-out). A handler that hands its message back, even if `on_exhausted="discard"` then drops it (`message.retry()`,
`requeue()`, `release()` or `dead_letter()`) leaves the id unclaimed, so the next delivery runs it
again. With [`auto_ack=False`](consuming.md#settling-explicitly), a message that its handler leaves unsettled keeps its id claimed for the task that
settles it later: the id is completed or released with the settlement, and released when the message comes back unsettled
(up to a second before its visibility timeout runs out, when the consumer stops or the Lambda invocation ends). Give such a task a
longer `lock_ttl` than it takes, and let it call `message.extend()` in good time: once the id is free, a copy of the message may
run beside it. When a stop cancels a message whose handler is done, the store is told all the same, for up to 5 seconds;
only the release of a message that was handed back is not repeated, so its claim may last until `lock_ttl`. When the store fails to mark an id completed after the handler succeeded, the message is
still acknowledged and the error reported (`consumer.error`): its claim then expires after
`lock_ttl`. `InMemoryIdempotencyStore` suits tests and single-process workers. It forgets
expired ids (a sweep at most once per `sweep_interval`, 60 s, touches only the expired ones) and
keeps at most `max_entries` ids (100,000 by default; beyond it the oldest completed ids are
forgotten first, which only weakens deduplication of old messages). Each id takes about 200 bytes,
and the store holds every id of the last `ttl` seconds up to that bound: at 100 messages per
second, the default `ttl` of 7 days would be 60 million ids (about 12 GB) with `max_entries=None`.
Give the in-memory store a shorter `ttl`, such as `idempotent(ttl=timedelta(hours=1))`: duplicates
from publishers and redeliveries after a lost delete usually arrive within minutes.

A message skipped as a duplicate is deleted, not dead-lettered: if the key was wrong, its publisher has to send it again.
And a store knows nothing of keys made another way, so after a change of `key=` a message that was handled under the old
one runs again: send only those that were skipped.

The message id is the publisher's (`fanferro.id`, stable across its retries). Messages without one
(AWS notifications, producers outside fanferro) get the SQS message id. The copies that a consumer sends back to its queue
keep it (in the attribute `fanferro.sqs-id`), so make a key of `message.id` rather than of `message.sqs_message_id`, which
each copy has anew: a copy that is sent before the key is known, as while S3 is out, would find no claim. So it is with `message.id` where SNS delivers
messages without a publisher's id and without raw delivery, whose copies do not name it yet: use raw delivery, or publish with an id. A redrive changes
both, unless the message was such a copy, and AWS's own duplicate
notifications arrive as separate SQS messages with ids of their own: key those on the body, such as
an S3 event record's bucket, key and `sequencer` (or version id), with `key=`.

A key of your own must differ from message to message. Take it from the body, or from an attribute that every
publisher sets: `message.attribute("order_id")` is `None` where it is missing, and a key made of `None` is the same
for all, so that every message after the first is deleted as a duplicate. Nothing fails then; a `config.warning` tells
once a process has skipped messages of five different ids for one key.

## Fan-out with filtering

One topic, one queue per consumer service; each subscription filters what it needs:

```python
events = client.topic("customer-events")
client.subscription(events, client.queue("email-service"), filter_policy={"fanferro.type": ["customer.signed_up.v1"]})
client.subscription(events, client.queue("search-indexer"))          # everything
client.subscription(events, client.queue("eu-billing"), filter_policy={"region": ["eu"]})
```

`fanferro.type` is set on every message published with a type, so filter policies on message
types work without custom attributes. Policies can also match prefixes, wildcards, IP ranges and
numeric ranges, for example `{"region": [{"prefix": "eu-"}], "amount": [{"numeric": [">=", 100]}]}`;
numeric conditions match `Number` attributes only, so publish such attributes as numbers
(`attributes={"amount": 150}`), not as strings. With `filter_policy_scope="MessageBody"`, policies
match (nested) fields of JSON bodies instead.

## Versioned messages

Evolve types with explicit versions and route by type or header:

```python
@fanferro.message_type("customer.signed_up.v2")
class SignedUpV2(BaseModel): ...

@router.route(SignedUpV1)
async def v1(event: SignedUpV1) -> None: await handle(upgrade(event))

@router.route(SignedUpV2)
async def v2(event: SignedUpV2) -> None: await handle(event)
```

Rules of thumb: additive changes keep the version; breaking changes get a new type name; consumers
deploy support for a new version before producers start sending it; `@message_type(name, *aliases)`
lets one class accept old names.

## Per-entity ordering

Use FIFO topics/queues with the entity id as group id (`group_id=lambda m: m.body.account_id`).
SNS delivers to FIFO queues from FIFO topics only, so subscribing a FIFO queue to a standard topic
raises `ConfigurationError` when it is declared (a FIFO topic can deliver to standard queues too).
Ordering is per group; throughput scales with the number of groups (enable high throughput with
`QueueAttributes(deduplication_scope="messageGroup", fifo_throughput_limit="perMessageGroupId")`).

## Competing consumers and back-pressure

Run the same consumer in several processes/hosts - SQS distributes messages. Inside a process,
tune `concurrency`/`prefetch`; protect fragile dependencies with `rate_limit`; stop receiving
during an outage with `consumer.pause()` (e.g. from a circuit breaker hook) and `resume()` later.

## Waiting for something outside

A handler that has to wait for minutes, for a confirmation or until an API is back, waits best in the handler. Heartbeats
keep the message, and no attempt and no receive is spent, as each `Retry`, `requeue()` or `release()` would. Raise
`concurrency` to the number of messages that may wait (a waiting handler costs little), with `idempotent()` a `lock_ttl` longer than they may wait, and limit what is scarce yourself:

```python
requests = asyncio.Semaphore(5)                       # at once, while hundreds of handlers wait
consumer = client.consumer(queue, concurrency=500)
```

Store each step, so that the process that gets the message after a crash goes on from there, and hand messages back
when the consumer [is stopping](consuming.md#lifecycle). What such a handler publishes at its end needs no outbox: the message
it consumes is the durable record. Publish with an `id=` made from the consumed one, then return; a crash in between publishes the
same id again.

## Long-running jobs

Heartbeats keep messages invisible for up to 12 hours. Use `handler_timeout` to cancel stuck
handlers, and make jobs resumable. (`Heartbeat(max_duration=...)` only stops the heartbeats: the handler goes on beside the redelivered message.) For jobs longer than
12 hours, acknowledge the message and track the job elsewhere (e.g. Step Functions).

## Large documents

Send references, not documents, when consumers might not need the bytes; otherwise enable
[claim checks](large-payloads.md) and let fanferro move the bytes through S3.
