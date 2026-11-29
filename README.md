# NYC subway streaming pipeline

A real-time pipeline for New York City subway data. A producer polls the MTA's GTFS-realtime
feeds and publishes every trip update, train position and service alert to **Redpanda**.
**Spark Structured Streaming** turns the events into arrivals, headways, prediction drift and
per-minute route activity. **Great Expectations** validates every micro-batch before it reaches
the **Postgres** warehouse, and failing rows go to a quarantine table. **Grafana** shows the
subway and the pipeline's own health. Everything runs in **Docker Compose**, and **GitHub
Actions** tests it from unit level up to the full stack.

![Subway live dashboard](docs/mta-live.png)

```mermaid
flowchart LR
    subgraph MTA["MTA GTFS-realtime (protobuf, ~30 s)"]
        F1[8 subway feeds]
        F2[subway alerts]
    end
    P["producer<br/>poll, decode, flatten<br/>idempotent Kafka producer"]
    subgraph RP["Redpanda"]
        T1[(mta.trip_updates)]
        T2[(mta.vehicle_positions)]
        T3[(mta.alerts)]
    end
    subgraph S["Spark Structured Streaming"]
        Q1["explode stop predictions"]
        Q2["STOPPED_AT reports<br/>dedupe in state, watermark 10 min"]
        Q3["1-min windows by route<br/>watermark 2 min, update mode"]
        Q4["alerts"]
        GX{{"Great Expectations<br/>per micro-batch"}}
    end
    subgraph PG["Postgres"]
        R[("raw.*")]
        M[("marts.*")]
        QU[("quarantine.records")]
        MO[("monitoring.*")]
    end
    F1 & F2 --> P --> T1 & T2 & T3
    T1 --> Q1 --> GX
    T2 --> Q2 --> GX
    T2 --> Q3 --> M
    T3 --> Q4 --> GX
    GX -- valid --> R --> M
    GX -- failed --> QU
    GX -- results --> MO
    M & MO --> G[Grafana]
    P -- /metrics --> PR[Prometheus] --> G
    RP -- /public_metrics --> PR
```

## Quick start

```bash
make replay      # replays recorded feeds; needs no network access
```

```bash
make up          # polls the live MTA feeds instead
```

| Service | URL |
|---|---|
| Grafana: *MTA subway live*, *MTA pipeline health* | http://localhost:3000 (anonymous view; admin/admin to edit) |
| Redpanda Console: topics and messages | http://localhost:8080 |
| Spark UI: Structured Streaming tab | http://localhost:4040 |
| Prometheus | http://localhost:9090 |
| Postgres | `psql postgresql://mta:mta@localhost:5433/mta` |

`make replay` publishes 15 minutes of recorded snapshots at once, timestamped to end now, so the
dashboards fill straight away. It then keeps replaying in real time. `make down` removes
everything, including topics, tables and Spark checkpoints.

## What the pipeline computes

The MTA publishes predictions, not a timetable. These measures need nothing but the
realtime feed:

| Measure | How | Where |
|---|---|---|
| **Arrivals** | A train reporting `STOPPED_AT` a platform. Deduplicated in Spark state, since a train dwelling 40 s shows up in two 30-second polls, and by the table's primary key. | `raw.train_arrivals` |
| **Headways** | Minutes between consecutive arrivals of the same route at the same platform (`lag()` over arrivals) | `marts.headways` |
| **Bunching** | Headways under 2 minutes | Grafana |
| **Prediction slip** | For each trip and upcoming stop, the *first* predicted arrival is kept and the *latest* is updated. Their difference is how much later the train is now expected than when first predicted, which serves as a delay measure without the static schedule. | `raw.stop_predictions`, `marts.route_delay_now` |
| **Trains in service** | Distinct trips per route per 1-minute window, from a Spark windowed aggregation | `marts.route_activity_1m` |
| **Active alerts** | Alerts still in the feed whose active period hasn't ended | `marts.active_alerts` |

## Design decisions

**Redpanda over Kafka.** It speaks the Kafka protocol, so the producer (`confluent-kafka`) and
Spark's Kafka source work unchanged. It runs as a single container without ZooKeeper or KRaft
setup, and it serves Prometheus metrics itself. Topics are keyed by trip, so all events for a
train land in one partition, in order. The producer uses `enable.idempotence` (which implies
`acks=all`), so its retries never duplicate events.

**Spark Structured Streaming with four queries.** Each query has its own checkpoint and output
mode: append for raw tables, *update* for the windowed aggregate. In update mode a window's row
is rewritten as late data arrives, until the watermark closes it. Spark runs in local mode in
one container; pointing `--master` at a cluster is the only change needed to scale out.

**Watermarks run on feed time, not on the train's own clock.** Each train reports its own
timestamp, and one bad clock would otherwise move the watermark hours ahead. Every record after
that would be dropped as late. The fixtures include that exact defect, an L train six hours in
the future, to show it doesn't break the pipeline.

**Effectively-once into Postgres.** `foreachBatch` is at-least-once: after a crash, Spark replays
the last batch with the same id. Each batch is written in one transaction that also inserts
`(stream, query_id, batch_id)` into `monitoring.batch_metrics`, and a batch already recorded
there is skipped. `query_id` is read from the checkpoint, so a fresh checkpoint, whose batch ids
restart at 0, isn't mistaken for a replay. The data tables use primary keys with `ON CONFLICT`
as a second guard. Both behaviours have tests.

**One micro-batch can hold several snapshots.** After downtime, or in a backfill, a batch holds
many polls of the same trip. The upsert keeps both the earliest and the latest prediction per
key rather than only the last row. Otherwise prediction slip would always read zero.

## Data quality

Each stream has a Great Expectations suite (`mta_stream/quality.py`) that runs on every
micro-batch. Every expectation has a severity:

- **error**: failing rows go to `quarantine.records` as JSON with the names of the failed checks, and are not loaded
- **warn**: the result is recorded, and the rows still load

| Check | Severity | Streams |
|---|---|---|
| `trip_uid`, `route_id`, `stop_id` not null | error | predictions, arrivals |
| `route_id` is a known subway route | error | predictions, arrivals |
| `stop_id` matches `^[A-Z0-9]{3}[NS]$` (platform with direction) | error | predictions, arrivals |
| predicted arrival within −1 h … +4 h of the snapshot | error | predictions |
| arrival not later than the snapshot reporting it (+60 s skew) | error | arrivals |
| direction is N or S | warn | predictions, arrivals |
| feed lag (snapshot → poll) within 0–300 s | warn | all |
| `alert_id` not null; header text present | error; warn | alerts |

Every expectation run is written to `monitoring.dq_results`, which feeds the *pipeline health*
dashboard: pass rate, failing expectations, and the latest quarantined records.

The fixtures contain one of each defect: a trip with no route, a malformed stop id, a 1970
arrival time, and a vehicle clock six hours ahead. The integration test checks that exactly
those rows are quarantined.

![Pipeline health dashboard](docs/mta-pipeline.png)

## Monitoring

- **MTA subway live** (Postgres): trains in service, headways, bunching, prediction slip by route, worst gaps, alerts, data freshness
- **MTA pipeline health**: rows written and quarantined per stream, micro-batch duration, feed lag and
  DQ pass rate (Postgres); events produced per topic, feed age and errors (producer Prometheus
  metrics); and log-end-offset growth per topic (Redpanda metrics)

The dashboards are generated by `scripts/build_dashboards.py` and provisioned from
`grafana/dashboards/`. Grafana reads Postgres through a `SELECT`-only role.

## CI/CD

`.github/workflows/ci.yml` runs on every push and pull request:

| Job | What it proves |
|---|---|
| `unit` | `ruff`; fixtures and dashboards match their generators; unit tests for protobuf decoding, replay timing, GX suites and Spark transformations (local Spark, no broker) |
| `integration` | Redpanda and Postgres in Docker. Replays the fixtures, runs the Spark job with `availableNow`, and checks row counts, exactly the expected quarantined rows, that the marts tell the fixture's story (the A is the most delayed route), that a rerun is a no-op, and that a replayed batch id is skipped |
| `stack` | Builds the image, starts all 7 services, waits for data, runs every Grafana panel query through Grafana's API, then restarts Spark and checks it resumes from checkpoints without reprocessing |

## Tests and fixtures

```bash
make install && make test                                       # 20 unit tests
docker compose up -d --wait redpanda postgres && make integration  # 6 end-to-end tests
```

The live MTA API isn't reachable from CI, so `scripts/make_fixtures.py` simulates trains on
nine routes and writes 30 snapshots of real GTFS-realtime protobuf, 30 s apart. Trains have
jittered headways and run times, and some pick up delays. A signal-problem alert on the A
starts three minutes in, and A trains are delayed more from then on. The data is synthetic;
the format, entity layout and stop-id conventions follow the MTA feeds. The generator is
deterministic, and CI checks the committed fixtures match it.

## Layout

```
mta_stream/
  config.py        feeds, topics, routes; settings from env vars
  feeds.py         GTFS-realtime protobuf -> JSON events
  producer.py      poll or replay -> Redpanda; Prometheus metrics on :8000
  stream_job.py    the four Spark streaming queries
  quality.py       Great Expectations suites and row-level split
  sink.py          idempotent Postgres writes (COPY + ON CONFLICT)
sql/               warehouse schema and views; read-only Grafana role
grafana/           datasource and dashboard provisioning, dashboards
prometheus/        scrape config
scripts/           fixture generator, dashboard generator, stack smoke test
tests/             unit and integration tests, fixtures
```

## Limitations

- **Live mode wasn't exercised against the real API while this was built.** The MTA endpoints
  weren't reachable from the build environment, so everything above was verified with the
  replayed fixtures. The feeds are keyless, and decoding uses Google's standard
  `gtfs-realtime-bindings`. MTA's NYCT protobuf extensions (train id, assigned flag) are
  ignored, and direction comes from the stop id's N/S suffix.
- **Slip is not schedule adherence.** Measuring delay against the timetable would mean
  joining the static GTFS schedule, which this pipeline doesn't load.
- **Arrivals are only as good as the polling.** A train stopped for less than the 30 s poll
  interval can be missed, and a missed arrival shows up as a doubled headway.
- **Restarting a replaying producer resends its backfill.** Use `make down` for a clean slate
  when replaying. Live mode has no such issue.
- **Single node.** Spark runs in local mode with RocksDB state, and Redpanda runs one broker
  with a replication factor of 1. That's fine for a laptop, not for production.
