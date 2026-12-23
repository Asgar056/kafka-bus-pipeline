# Design document

Asgar Mammadov, student ID `<STUDENT ID>`. Line numbers refer to the files at the tag `v1.0`.

## 1. Partition count, message key and ordering

**Key: `bus_id`** (`src/pipeline/producer.py:41`, `record.key`). Kafka sends every message with
the same key to the same partition, and a partition is read in order, so **all events of one bus
are consumed in exactly the order they were produced**. That is the only ordering the windowing
needs, because the watermark is kept per bus (`src/pipeline/windowing.py:43`). There is no order
between different buses, and none is required.

The producer uses `enable.idempotence=True` and `acks=all` (`src/pipeline/producer.py:26-27`).
Without idempotence, a failed send that is retried can land behind the next message of the same
key and break the order; with it, the broker rejects out-of-sequence writes.

**Partitions: 6** (`config/pipeline.env:22`, `KAFKA_PARTITIONS`).

* Parallelism is capped by the partition count: up to six consumers in the group can work at once.
  One consumer reaches about 35,000 events/s (see Measurements), while the fleet produces 20 events/s
  in real time and 1,200 events/s at replay speed 60, so one consumer has a large reserve and six
  is room to grow, not a need today.
* 40 keys over 6 partitions gives each partition about 6–7 buses, so the load is even. Far more
  partitions than keys would leave many partitions empty.
* The partition count must never change later: Kafka maps a key with `hash(key) mod partitions`,
  so adding partitions would move buses to other partitions and the order between their old and
  new events would be lost. Automatic topic creation is off in the broker, the topic is created
  explicitly, and `ensure_topic` stops with an error if an existing topic has a different count
  (`src/pipeline/kafka_admin.py:21-25`).

## 2. Killed after the database write, before the offset commit

Order of operations in `PipelineConsumer.process` (`src/pipeline/consumer.py`):

* line 102: `write_with_retry` → `write_batch` commits one PostgreSQL transaction;
* line 109: `self.consumer.commit(offsets=..., asynchronous=False)`, only after that.
* Auto-commit is off (`consumer.py:68-69`), so Kafka never commits an offset on its own.

If the process is killed between those two lines, the rows are in PostgreSQL but Kafka still has
the old offset. After the restart (or after the group gives the partitions to another consumer,
within `session.timeout.ms` = 10 s) the same messages are delivered again.

**The line that makes this safe is `src/pipeline/sink.py:109`**, inside `_claim_new_events`:

```sql
INSERT INTO processed_events (event_id) SELECT unnest(%s::text[])
ON CONFLICT (event_id) DO NOTHING RETURNING event_id
```

It runs in the same transaction as the window update, so an event ID is in `processed_events`
if and only if that event was applied. On redelivery `RETURNING` gives back no IDs, the batch
contributes nothing, and the windows are not touched. Dead letters are protected the same way by
their primary key `(topic, partition, offset, kafka_timestamp)` and `ON CONFLICT DO NOTHING`.

This is tested in three ways: `CRASH_AFTER_BATCHES` exits with `os._exit` exactly between the two
lines (`consumer.py:107`); `tests/test_sink_integration.py::test_same_batch_twice_changes_nothing`
writes one batch twice against real PostgreSQL and compares every table; and the kill test in the
README showed identical result fingerprints for all three window settings.

**Why the upsert alone is not enough.** The assignment suggests an upsert keyed by window and
entity (`sink.py:137`). That upsert writes a new *total*, which is correct only if the total was
computed from events that are not already in it. Without the event-ID check, a redelivered batch
would be added a second time and every count in it would double. The upsert makes the write
repeatable; `processed_events` makes the *input* repeatable.

**What the transaction protects against.** A crash in the middle of a batch (for example after
the windows were written but before the watermarks) cannot leave half a batch, because all of
`write_batch` is one transaction (`sink.py:70`). `test_failed_batch_leaves_no_trace` checks this.
`entity_progress` rows are locked with `FOR UPDATE` (`sink.py:96-100`), so two consumers that
briefly own the same partition during a rebalance cannot both update one bus.

## 3. When is a window closed, and what happens to an event after that?

For each bus, `watermark = newest valid event time of that bus − allowed lateness`
(`src/pipeline/windowing.py:43-45`). A window `[start, start + size)` is closed when
`start + size ≤ watermark` (`windowing.py:47-49`). Example with 60 s / 30 s: the window
06:00:00–06:01:00 of bus-007 closes as soon as an event of bus-007 with time ≥ 06:01:30 has
been seen.

* Event of an **open** window, even out of order: added to its correct window (count + 1,
  sum + value), and the upsert rewrites that row.
* Event of a **closed** window: `add` returns a `LateEvent` (`windowing.py:55`) and the event goes
  to the `late_events` table with its window and the watermark at that moment (`sink.py:79`).
  It is not added to `window_results`, and it is not dropped.

Event time is used, never the arrival time or the consumer's clock, so the decision depends only
on the data and gives the same answer on every replay. The watermark is per bus because ordering is
only guaranteed per key (answer 1); a global watermark would depend on partition interleaving.

Known limits: a bus that stops sending keeps its last window open forever (there is no idle
timeout, because that would need processing time and break reproducibility); `window_status`
shows `is_closed` for each window. A future timestamp would push the watermark forward, which is
why times more than 5 minutes ahead are rejected (`src/pipeline/validation.py:71`).

## 4. Delivery guarantee and how to strengthen it

**Kafka → consumer: at-least-once.** An offset is committed only after its batch is stored, so a
message can be read twice but never skipped. A database outage does not skip anything either:
`write_with_retry` retries the same batch for up to two minutes and then stops the process, and
Docker restarts it from the last committed offset.

**End to end: effectively-once results.** Because duplicate event IDs are filtered inside the
same transaction, each event changes the results at most once, so after any number of crashes the
tables equal those of a single clean run. Producing the same file into Kafka twice also changes
nothing (README, kill test).

**What it does not guarantee, and what I would change:**

1. *Producer side.* If the producer crashes and is restarted, it replays the file from the start.
   The duplicates are removed by event ID, so results stay right, but this depends on IDs being
   unique at the source. A source without IDs would need Kafka transactions or a content hash.
2. *`processed_events` grows forever.* In production I would partition it by day and drop
   partitions older than the longest possible redelivery delay. The alternative is to store the
   consumed offset per partition in PostgreSQL in the same transaction and seek to it on start;
   that is exactly-once per partition without one row per event, but it does not remove the
   duplicates of a producer that resends.
3. *Single broker, replication factor 1.* A lost broker disk loses unconsumed data. Production
   would use 3 brokers, `replication.factor=3`, `min.insync.replicas=2`.
4. *Late data.* Late events are stored but not merged. If needed, a correction job could add
   `late_events` into a separate "corrected" table.
5. *Poison batch.* A batch that fails with something other than a connection error (for example
   a bug) stops the consumer, which is safer than skipping it. Monitoring of the healthcheck would
   alert on it.

## Measurements

**How.** `docker compose run --rm benchmark` (`src/pipeline/benchmark.py`) generates the replay
(72,000 events), produces all of it into a fresh topic first, so the producer does not limit the
result, and then lets one consumer drain the topic into a fresh database, once per batch size.
The time is measured from the first batch received to the last offset commit, and the consumer
reports how much of that time went to validation, the database transaction and the offset commit.
The real results are not touched.

**Result** (test machine, 2 CPU cores, PostgreSQL 16 on the same machine):

| `BATCH_SIZE` | events/s | validation | database | offset commit |
|---|---|---|---|---|
| 1 | 1,748 | 5% | 67% | 24% |
| 100 | 29,524 | 23% | 68% | 7% |
| **1,000 (default)** | **35,315** | 33% | 62% | 2% |
| 5,000 | 32,948 | 27% | 47% | 1% |

The producer alone sends about 221,000 events/s. These numbers were measured with librdkafka's
built-in Kafka cluster on one machine; on the Compose stack run `benchmark` again and put the
new numbers here, they will be lower because Kafka and PostgreSQL then run in containers.

**What limits it.**

* **The PostgreSQL commit per batch.** With one event per batch every message pays for a
  transaction with `fsync` and a synchronous offset commit, so the rate is about 1,700/s.
  Bigger batches spread that cost, and at 1,000 events it is no longer dominant.
* **Python CPU.** At 1,000 per batch, JSON parsing and validation take a third of the time, and the
  rest of the database part is building the arrays for `unnest`. One Python process uses one core.
* **Above 1,000** it gets slower again: larger statements and the `processed_events` index
  grow, and the time saved on commits is gone.
* **Scaling out.** The next step is more consumers in the same group, up to the 6 partitions; the
  row locks in `entity_progress` keep them safe. After that the database is the shared limit.
* **Replay speed.** In normal runs the speed is set by `REPLAY_SPEED`: at 60 the producer sends
  only 1,200 events/s, about 3% of what the consumer can take, so the consumer is idle most of the time.
