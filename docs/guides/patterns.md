# Patterns

## Transactional outbox

Publishing directly after a database commit loses messages when the process dies in between;
publishing before the commit sends messages for changes that roll back. The outbox makes the
database the source of truth:

1. Encode the message before the transaction, `prepared = await topic.prepare(event)`, and insert
   `prepared.message_id`, `prepared.to_json()` and `prepared.fifo_group` into a table in the
   transaction. `prepare` looks the topic up once, then needs no network: an event that needs a value
   from the transaction (a new balance) can be prepared inside it once the client is provisioned.
2. A relay publishes pending rows and marks them: `OutboxRelay(client, store).run()`. The store is
   a small class on your database: use the one below for PostgreSQL, `SqliteOutbox` for SQLite, or
   write one and [check it](#checking-a-store).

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

relay = fanferro.outbox.OutboxRelay(client, outbox)
await client.run()   # runs the relay, beside the client's consumers if it has any
```

Prepare before the transaction, not inside it: another writer would wait for the topic lookup.
Published rows are deleted; rows given up stay with `abandoned = 1` and their last `error`.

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
seconds, the relay's `round_timeout`, and then marks what it published). When the first of the two relays then fails or releases a
record, the PostgreSQL store above ends the claim of the second as well, and a third may send a FIFO group
at the same time, so give that lease room. `SqliteOutbox` leaves a claim that another relay took over alone.

### What the relay does

A round marks the rows it published as soon as it knows, also when it fails or its task is
cancelled at shutdown, and releases the claims of the rows it did not attempt with the optional
`release(records)`. Without that method the relay calls `mark_failed` for them, which counts an
attempt, and leaves the claims of rows that wait for a destination that refuses every message
(below) to run out with their lease. An error of the store while recording one row's failure is
reported and does not end the round. When marking published rows fails, the relay pauses for
`poll_interval` and marks them once more; if that fails too, they are published again when their
lease ends, not before. A relay that is stopped or cancelled marks them once more at once. A row may
be marked published more than once.

`client.run()` runs the relays created with the client beside its consumers, or a relay alone. On SIGTERM the
consumers drain first; then each relay ends its round, makes one more for what their last handlers added, and
marks what it published. `client.close()` waits for a relay that runs in a task of your own in the same way.
Cancelling a relay, as `asyncio.run` does with every task that is left, releases its claims too, but a store may not know whether a claim
that was cancelled as it committed went through: then up to a batch of rows, and their FIFO groups,
wait for the lease to end. The PostgreSQL store above has that gap for the moment of its commit;
`SqliteOutbox` waits for its transaction and releases them.

Delivery is at least once (a crash between publish and mark republishes). The message id is
stable: FIFO destinations deduplicate it; standard destinations need idempotent consumers
(below). Rows for standard destinations go out in batches of ten, up to eight at once per
destination, and FIFO rows one by one in order within their message group, up to eight groups at once
per destination; a failure holds back the rest of its group. The destinations are sent to at the same
time. The relay calls the store one call at a time.

A round ends after at most `OutboxRelay(round_timeout=30)` seconds, also when AWS or the database
does not answer. It marks what was published and releases the rest without counting an attempt; a
message that AWS accepted without an answer is sent again, as after any timeout. Make `round_timeout`
longer than the upload of your largest payload takes, since a row that needs more is never published
(the log names it), and keep it below the lease of the store: a relay that went on after its lease would send rows that another one has
claimed. The limit does not cover marking, nor a store that does not
give up a call when it is cancelled (`SqliteOutbox` waits for its `timeout`): a database that hangs then
holds the relay up until its driver gives up, so set a timeout there too (asyncpg: `command_timeout=30`).

A destination that accepted nothing when it was last tried is *in trouble*, whatever the reason: it refuses
every message, AWS throttles or fails, or there was no answer. Its rows then wait, and the relay looks past
up to 1,000 of them for those of other destinations. It is tried again with one row, after pauses that double
from `poll_interval` to 10 seconds, and last at least twice as long as the last try took, so that tries that
hang leave the larger part of the time to the others. One row that is accepted ends the trouble. **So what
waits goes out at most 10 seconds after the trouble ends, or twice the time the last try took if that is longer
(three `round_timeout`s in all if there was no answer), and one `round_timeout` later when another destination
gives no answer then.** While many rows wait, rounds without a row to publish are further apart, a
`poll_interval` for each `batch_size` of them and at most 10 seconds, so that a long outage does not keep the
database busy. New rows of a destination that works may then wait that long.

A row (or FIFO group) that gets no answer while others of its destination do, such as an upload that takes too
long, is treated as a destination of its own from then on, and rows whose large payload S3 does not take as one
for the bucket (while S3 gives no answer, each new one holds up one round first). With a store that has no `release`, rows that wait may also have to wait for their lease.

When the store fails, the relay pauses for longer after each round too, up to 10 seconds.

A row that is refused for what it is (an invalid attribute, too large) is given up after
`OutboxRelay(max_attempts=10)` such attempts, with `mark_abandoned`, so that it does not hold back
the rows behind it; a FIFO group then continues with its next row. Inspect given-up rows, and reset
`abandoned_at` (and `attempts`) to relay them again.

Every other row waits until it is published, however long that takes. Throttling, timeouts, network
errors and rounds spent behind an earlier row of a FIFO group do not count as attempts, and neither
do errors that would refuse any message: a missing permission, expired credentials, a KMS key, a
topic or queue that does not exist. The relay logs such a destination once as an error
(`fanferro.outbox`). Rows of a destination that is gone for good wait too: mark
them abandoned yourself.

### Watching a relay

`relay.health()` tells whether the relay works, `client.health()` includes every relay created with the
client, and so do the probes of [`fanferro.health`](deployment.md#health-checks). The split is that of
consumers:

* **not live** (`problems()`): a round is stuck, waiting for one answer for more than a minute (two with
  `SqliteOutbox`, which waits for other writers), which a restart ends. This is mostly a database that hangs while the relay marks what it published: the relay
  gives up a claim or a publish by itself after `round_timeout`, and tries again.
* **not ready** (`not_ready()`): the relay does not run, its store fails, a destination refuses every
  message (`refusing`), or one has accepted nothing for a minute for another reason. A restart does not
  help, so the relay stays live and goes on trying.

A relay that you drive with `run_once()` yourself is not part of `client.health()`. A relay that ended stays,
not ready, until another of its `name` (`"outbox"` unless you give one) runs: name them when a client has several.

```python
health = relay.health()                  # fanferro.RelayHealth
health.not_ready()                       # e.g. ("outbox relay outbox cannot publish to orders: AccessDeniedError AccessDenied",)
health.oldest_pending_at                 # when the oldest row that the relay could not publish was prepared, or None
```

`oldest_pending_at` needs nothing from the store: the message ids that fanferro gives tell when they were
made (a message with an id of your own counts from the `created_at` that the store puts into
`OutboxRecord`, or else from its latest claim). It knows the rows that the relay claims, which are the
oldest ones, but not those another relay holds or that cannot be read. Alert on both: readiness, and
its age, which also tells of single rows that go nowhere in a relay that is ready.
To count every row, query the table.

Runnable version: `examples/transactional_outbox.py`.

## Idempotent consumer (inbox)

Make side effects and "I processed message X" one atomic step:

```python
@consumer.route(PaymentCaptured)
async def apply(message: fanferro.Message[PaymentCaptured]) -> None:
    async with db.transaction():
        inserted = await db.execute(
            "INSERT INTO processed_messages (id) VALUES ($1) ON CONFLICT DO NOTHING", message.id)
        if inserted == "INSERT 0 0":
            return                                  # duplicate: already applied
        await db.execute("UPDATE balances SET ...")
```

For handlers whose effects are not in your database, `fanferro.idempotency.IdempotencyMiddleware`
claims the message id in a store (as the key `"<queue>:<message id>"` by default, `key=` to change
it; ids longer than 200 characters, which senders may choose, are hashed into `sha256:<hex>`;
implement `IdempotencyStore` on Redis/DynamoDB; `claim` may return a `Claim` or its string value)
and skips completed ids (`message.duplicate`). A message
whose id another worker holds is postponed by `retry_delay` (30 s) until that claim is completed
or released, or expires after `lock_ttl` (15 minutes; a worker that crashed holds it that long).
Postponements are not processing attempts, so they never use up `RetryPolicy.max_attempts`: on
standard queues the message is sent back as a copy that keeps its attempt number (which also resets
SQS's receive count); on FIFO queues its visibility changes, and only the consumer that postponed it
leaves its next receive out of the attempt count (another consumer process counts it), and SQS
counts every receive toward `max_receive_count`. A handler that hands its message back (`message.retry()`,
`requeue()`, `release()` or `dead_letter()`) leaves the id unclaimed, so the next delivery runs it
again. When the store fails to mark an id completed after the handler succeeded, the message is
still acknowledged and the error reported (`consumer.error`): its claim then expires after
`lock_ttl`. `InMemoryIdempotencyStore` suits tests and single-process workers. It forgets
expired ids (a sweep at most once per `sweep_interval`, 60 s, touches only the expired ones) and
keeps at most `max_entries` ids (100,000 by default; beyond it the oldest completed ids are
forgotten first, which only weakens deduplication of old messages). Each id takes about 200 bytes,
and the store holds every id of the last `ttl` seconds up to that bound: at 100 messages per
second, the default `ttl` of 7 days would be 60 million ids (about 12 GB) with `max_entries=None`.
Give the in-memory store a shorter `ttl`, such as `idempotent(ttl=timedelta(hours=1))`: duplicates
from publishers and redeliveries after a lost delete usually arrive within minutes.

The message id is the publisher's (`fanferro.id`, stable across its retries). Messages without one
(AWS notifications, producers outside fanferro) get the SQS message id, and AWS's own duplicate
notifications arrive as separate SQS messages with ids of their own: key those on the body, such as
an S3 event record's bucket, key and `sequencer` (or version id), with `key=`.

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

## Long-running jobs

Heartbeats keep messages invisible for up to 12 hours. Use `Heartbeat(max_duration=...)` to give up
earlier, `handler_timeout` to cancel stuck handlers, and make jobs resumable. For jobs longer than
12 hours, acknowledge the message and track the job elsewhere (e.g. Step Functions).

## Large documents

Send references, not documents, when consumers might not need the bytes; otherwise enable
[claim checks](large-payloads.md) and let fanferro move the bytes through S3.
