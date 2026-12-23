# Bus Telemetry Streaming Pipeline

Python producer → Apache Kafka → Python consumer with tumbling windows → PostgreSQL.
Individual Project, Data Engineering, Fall 2026.

| | |
|---|---|
| Author | **Asgar Mammadov** ([Asgar056](https://github.com/Asgar056)) |
| Student ID | **M2026200688** |
| Window size / allowed lateness | **60 s / 30 s** (2026200688 mod 3 = 1) |

The design document with the four required answers is in [docs/DESIGN.md](docs/DESIGN.md).

## How to run

Prerequisites: Docker Desktop (with Compose v2) and Git.

```bash
git clone https://github.com/Asgar056/kafka-bus-pipeline.git
cd kafka-bus-pipeline
docker compose up --build
```

That single command starts PostgreSQL and Kafka, applies the SQL migrations, starts the consumer,
and then the producer writes the replay file and replays it into Kafka. With the default speed
(`REPLAY_SPEED=60`, one hour of data per minute) the replay takes about one minute.

Then, in a second terminal:

```bash
docker compose run --rm verify       # recompute everything with Pandas and compare
docker compose run --rm benchmark    # throughput measurement (uses its own topic and database)
docker compose run --rm producer     # replay the same file again: results must not change
docker compose down -v               # stop and delete all data
```

Look at the results:

```bash
docker compose exec postgres psql -U pipeline -c "SELECT * FROM window_status ORDER BY entity_id, window_start LIMIT 20"
docker compose exec postgres psql -U pipeline -c "SELECT reason, count(*) FROM dead_letters GROUP BY 1 ORDER BY 2 DESC"
docker compose exec postgres psql -U pipeline -c "SELECT count(*) FROM late_events"
```

Unit tests without Docker (Python 3.12):

```bash
pip install -r requirements-dev.txt
pytest -q                     # the 4 database tests are skipped
TEST_DB_ADMIN="host=localhost user=postgres dbname=postgres" pytest -q   # with a local PostgreSQL
```

### Services

| Service | Role | Healthcheck |
|---|---|---|
| `secrets-init` | creates a random database password in the `secrets` volume on first start | runs once |
| `postgres` | PostgreSQL 16, data in the named volume `pgdata` | `pg_isready` over TCP |
| `kafka` | Apache Kafka 3.9 in KRaft mode (no ZooKeeper), automatic topic creation off | `kafka-broker-api-versions.sh` |
| `migrate` | applies `migrations/*.sql` once each | runs once |
| `consumer` | validation, windowing, sink; `restart: unless-stopped` | heartbeat file younger than 30 s |
| `producer` | writes the replay file and replays it; exits with code 0 | runs once, after the consumer is healthy |
| `verify`, `benchmark` | tools, profile `tools`, started with `docker compose run` | |

No password is stored in the repository: `secrets-init` generates one, PostgreSQL reads it through
`POSTGRES_PASSWORD_FILE`, and the Python services read it through `DB_PASSWORD_FILE`.
`.env` files are ignored by Git.

## Event source

A simulator of a city bus fleet (`src/pipeline/simulator.py`). I chose a simulator over a live API
because the assignment needs a reproducible stream and exact control over the faults; the output
depends only on the seed.

* 40 buses (`BUS_COUNT`) report their speed every 2 seconds (`REPORT_INTERVAL_SECONDS`)
  for one hour of event time (`DURATION_SECONDS`), starting 2026-12-01 06:00 UTC: 72,000 events.
* Each bus has its own random phase, speed changes as a random walk between 5 and 75 km/h,
  and about 2% of the time the bus reaches a stop and reports 0 km/h for 10 to 30 seconds.

Fields of one event (the Kafka message value, JSON, UTF-8):

| Field | Type | Meaning | Required role |
|---|---|---|---|
| `event_id` | string | `bus-007-s42-000123`: bus, seed, sequence number | unique identifier |
| `event_time` | string | ISO 8601 in UTC with milliseconds, `2026-12-01T06:04:06.250Z` | event timestamp |
| `bus_id` | string | `bus-001` … `bus-040` | entity identifier |
| `speed_kmh` | number | speed in km/h, one decimal | numeric field |

The Kafka message key is `bus_id`.

### Replay file

`data/replay.jsonl` (in the `replay` volume) has one line per message in **arrival order**:

```json
{"arrival_ms": 1796104806250, "key": "bus-007", "payload": "{\"event_id\": ...}", "fault": null}
```

`payload` is exactly the text that is sent to Kafka. `fault` (`late`, `expired`, `malformed` or
`null`) is only a label for humans; it is never sent and the verification does not use it.
The producer sleeps so that the gap between two sends equals the gap between their `arrival_ms`
divided by `REPLAY_SPEED` (`0` means as fast as possible). The same seed always produces a
byte-identical file (`tests/test_faults.py`).

## Fault injection (`src/pipeline/faults.py`)

All settings are in `config/pipeline.env`; the random generator is seeded with `SEED`.

| Setting | Default | Effect |
|---|---|---|
| `LATE_SHARE` | 0.08 | share of events that arrive late and out of order (includes the next line) |
| `EXPIRED_SHARE` | 0.02 | part of the late events delayed by window + lateness + 15 to 75 s, so they arrive after their window is closed |
| `MALFORMED_SHARE` | 0.02 | share of messages whose payload is broken |
| `MALFORMED_BURST` | 100 | how many of the malformed messages come as one uninterrupted burst |

With the defaults 8% of events are late (6% within the allowance, 2% after it) and 2% are
malformed, above the required 5% and 1%. A late event within the allowance is delayed by
6 seconds up to the allowed lateness, which puts it behind newer events of the same bus. The test
`test_default_fault_shares_are_real` does not trust the labels: it measures the delivered stream
and checks the shares for all three window settings.

Kinds of malformed messages: truncated JSON, random text, a missing field, an unparseable time,
a time in the year 2099, a non-numeric speed, and a speed outside the physical range.

## Validation rules (`src/pipeline/validation.py`)

A message is valid only if all rules pass; otherwise it goes to `dead_letters` with the reason code.

| Reason | Rule |
|---|---|
| `empty_message` | the message has a value |
| `invalid_json` | UTF-8 text that parses as JSON (no `NaN`/`Infinity`, no extreme nesting) |
| `not_an_object` | the JSON is an object |
| `missing_field` | `event_id`, `event_time`, `bus_id`, `speed_kmh` are present and not `null` |
| `invalid_identifier` | `event_id` and `bus_id` are strings of 1–64 characters `A-Z a-z 0-9 _ -` |
| `invalid_timestamp` | `event_time` is ISO 8601 **with a time zone**, after 1970 |
| `timestamp_in_future` | `event_time` is at most 5 minutes after the consumer's clock |
| `value_not_numeric` | `speed_kmh` is a JSON number (not a string, not `true`) |
| `value_out_of_range` | 0 ≤ `speed_kmh` ≤ 150 |

The future-time rule matters: one event with a broken clock would otherwise move the watermark
of its bus into the future and close all its windows. A dead letter stores the raw key and
payload as bytes, so even invalid UTF-8 is kept exactly. Validation never raises out of the
consumer, so a burst of 100 malformed messages is just 100 rows in `dead_letters`.
If the same event ID arrives twice, the first copy is counted and later copies are ignored.

## Windows and lateness

| Student ID mod 3 | Window size | Allowed lateness |
|---|---|---|
| 0 | 30 s | 10 s |
| 1 | 60 s | 30 s |
| 2 | 120 s | 60 s |

The consumer reads `STUDENT_ID` from `config/pipeline.env` and picks the row itself
(`src/pipeline/config.py`); a letter prefix such as `M` is ignored and it refuses to start without
an ID. My ID M2026200688 gives 2026200688 mod 3 = 1, so **60 s windows and 30 s allowed lateness**.

Windows are tumbling and aligned to the epoch: an event at time *t* belongs to
`[t - t mod size, t - t mod size + size)`.

**Watermark rule.** For each bus, `watermark = newest valid event time seen for that bus − allowed
lateness`. A window is **closed** when `window_end ≤ watermark`. An event whose window is still
open updates it, however out of order it is. An event whose window is closed goes to `late_events`
and is not added to the results. The watermark never moves backwards.

The watermark is per bus, not global, because Kafka only orders messages within one key. With a
global watermark the result would depend on how the six partitions happen to interleave, and two
runs of the same file could disagree. Per bus, the result depends only on the order of that bus's
events, which Kafka guarantees, so every run gives the same tables (proved by the tests and by
the kill tests below). The windowing code is in `src/pipeline/windowing.py` and imports nothing
from Kafka or PostgreSQL.

## Tables (`migrations/`)

| Table | Primary key | Content |
|---|---|---|
| `window_results` | `(entity_id, window_start)` | `window_end`, `event_count`, `value_sum`, `value_avg` (generated = sum / count) |
| `late_events` | `event_id` | valid events that came after their window closed, with the window and the watermark at that moment |
| `dead_letters` | `(topic, partition, offset, kafka_timestamp)` | raw key and payload (`BYTEA`), `reason`, `detail` |
| `entity_progress` | `entity_id` | newest event time per bus, i.e. the watermark state |
| `processed_events` | `event_id` | IDs of every event already applied, used to skip redelivered messages |
| `pipeline_settings` | single row | window size and lateness the data was built with |
| view `window_status` | | `window_results` plus `is_closed` |

The sum is stored and the average is generated, because an average cannot be updated correctly
when a late event arrives, but a sum and a count can. `pipeline_settings` stops the consumer if
someone changes `STUDENT_ID` without resetting the database, instead of mixing two window sizes.

## Delivery approach

At-least-once delivery from Kafka plus an idempotent, transactional sink, which gives
**effectively-once results**:

1. Auto-commit is off. The consumer reads up to `BATCH_SIZE` messages.
2. One PostgreSQL transaction writes the dead letters, records the event IDs in
   `processed_events` (`ON CONFLICT DO NOTHING RETURNING`, so already-seen events drop out),
   updates the windows with an upsert keyed by `(entity_id, window_start)`, writes late events
   and saves the watermarks.
3. Only after that commit succeeds are the Kafka offsets committed.

If the consumer dies anywhere, Kafka redelivers the batch and step 2 turns it into a no-op.
The details and the line numbers are in [docs/DESIGN.md](docs/DESIGN.md).

## Verification

`src/pipeline/verify.py` reads only the replay file and recomputes everything with Pandas: it
re-implements the validation rules, drops duplicate IDs, assigns windows with integer
arithmetic, computes each bus's running watermark with `groupby().cummax()`, separates late
events, and aggregates count and mean per window. It does not import the pipeline's validation or
windowing code. It then compares four things with PostgreSQL: window counts, window averages,
the set of late event IDs and the set of distinct dead-letter payloads. Exit code 0 means all match.

```
check                      replay file    database  differences
window counts                     2400        2400            0
window averages                   2400        2400            0
late events                       1440        1440            0
dead letters (distinct)           1423        1423            0
RESULT: MATCH
```

(Output for my settings, mod 3 = 1. Dead letters are compared as distinct payloads because the random
"missing field" corruption can produce the same text twice; all 1,440 messages are stored.)

### Kill and restart test

I ran this for all three window settings, and a shorter version (`kill -9` of the consumer
container, then the whole file replayed again, then `verify`: MATCH) on the real Docker Compose
stack. Each run: a clean run to get a reference fingerprint
(MD5 of all result tables), then a fresh database and a new consumer group, then

1. `CRASH_AFTER_BATCHES=10`: the consumer exits right after the 10th database commit and
   **before** the offset commit, which is the exact case from design question 2;
2. five more `kill -9` at random moments while it is writing;
3. a final consumer drains the rest;
4. the same replay file is produced into Kafka a second time.

| mod 3 | Fingerprint after the kills = clean run | `verify` after the second replay | Duplicates skipped |
|---|---|---|---|
| 0 | yes | MATCH | 70,560 of 70,560 valid |
| 1 | yes | MATCH | 70,560 |
| 2 | yes | MATCH | 70,560 |

After a crash the restarted consumer logged hundreds of `duplicates` and zero changes for them,
which is the protection working. The CI job `end-to-end` repeats a shorter version of this test
on the Docker Compose stack. To try it by hand:

```bash
CRASH_AFTER_BATCHES=5 docker compose up -d   # consumer dies after its 5th DB commit
docker compose up -d consumer                # start it again without the fault
docker compose kill -s SIGKILL consumer && docker compose up -d consumer
docker compose run --rm verify --wait 120
```

## Measurements

See [docs/DESIGN.md, section Measurements](docs/DESIGN.md#measurements).
Short version: about 51,000 events/s for one consumer with batches of 1,000 (Docker Desktop on my
laptop), limited by the PostgreSQL transaction per batch; with one event per batch it drops to
about 280 events/s because every message then pays for a database commit and a synchronous offset
commit.

## Project structure

```
config/pipeline.env          all settings (no secrets)
migrations/                  SQL migrations, applied by pipeline.migrate
src/pipeline/
  config.py                  settings, student ID -> window parameters
  simulator.py               event source
  faults.py, replay.py       fault injection and the replay file
  producer.py, kafka_admin.py
  validation.py              rules, no Kafka/DB imports
  windowing.py               tumbling windows and watermark, no Kafka/DB imports
  sink.py                    PostgreSQL transaction per batch
  consumer.py                Kafka loop, offset commit after DB commit
  verify.py                  independent Pandas recomputation
  benchmark.py               throughput measurement
tests/                       pytest: 51 unit tests + 4 database tests
.github/workflows/ci.yml     lint + tests on every pull request, end-to-end kill test
```

## Git workflow

Each part was built on its own branch (`feat/event-source`, `feat/windowing`, `feat/safe-sink`,
`feat/verification`, `build/docker`, `ci/github-actions`, `docs/design`) with conventional commit
messages and merged into `main` with a merge commit. The history of `main` is never rewritten.
