-- Warehouse for the MTA streaming pipeline. Applied by Postgres on first start
-- (docker-entrypoint-initdb.d) and by `python -m mta_stream.sink --init`. Idempotent.

create schema if not exists raw;
create schema if not exists marts;
create schema if not exists monitoring;
create schema if not exists quarantine;

-- Latest prediction per trip x stop. first_* is kept from the first time the stop was
-- predicted, so latest - first is how far the train has slipped since then.
create table if not exists raw.stop_predictions (
    trip_uid                 text        not null,
    stop_id                  text        not null,
    route_id                 text        not null,
    direction                char(1),
    feed                     text        not null,
    first_predicted_arrival  timestamptz not null,
    latest_predicted_arrival timestamptz not null,
    first_seen_feed_ts       timestamptz not null,
    last_seen_feed_ts        timestamptz not null,
    update_count             integer     not null default 1,
    primary key (trip_uid, stop_id)
);
create index if not exists stop_predictions_last_seen on raw.stop_predictions (last_seen_feed_ts);

-- One row per observed arrival: a train reported STOPPED_AT a stop. The first report
-- wins, so replays after a crash and repeated sightings of a dwelling train add nothing.
create table if not exists raw.train_arrivals (
    trip_uid      text        not null,
    stop_id       text        not null,
    route_id      text        not null,
    direction     char(1),
    feed          text        not null,
    arrived_at    timestamptz not null,
    feed_ts       timestamptz not null,
    ingested_at   timestamptz not null,
    primary key (trip_uid, stop_id)
);
create index if not exists train_arrivals_stop_time on raw.train_arrivals (stop_id, arrived_at);
create index if not exists train_arrivals_time on raw.train_arrivals (arrived_at);

create table if not exists raw.service_alerts (
    alert_id      text primary key,
    route_ids     text[]      not null,
    effect        text,
    header_text   text,
    active_start  timestamptz,
    active_end    timestamptz,
    first_seen    timestamptz not null,
    last_seen     timestamptz not null
);

-- Spark windowed aggregate: one row per route x 1-minute event-time window.
-- Late data within the watermark updates the row in place.
create table if not exists marts.route_activity_1m (
    window_start      timestamptz not null,
    route_id          text        not null,
    active_trains     integer     not null,
    position_updates  integer     not null,
    stopped_reports   integer     not null,
    avg_feed_lag_s    double precision,
    max_feed_lag_s    double precision,
    updated_at        timestamptz not null default now(),
    primary key (window_start, route_id)
);

-- Rows that failed an error-severity expectation, kept whole for debugging.
create table if not exists quarantine.records (
    id              bigserial primary key,
    stream          text        not null,
    query_id        text        not null,
    batch_id        bigint      not null,
    failed_checks   text[]      not null,
    record          jsonb       not null,
    quarantined_at  timestamptz not null default now()
);
create index if not exists quarantine_records_time on quarantine.records (quarantined_at);

-- One row per expectation per micro-batch.
create table if not exists monitoring.dq_results (
    stream            text        not null,
    query_id          text        not null,
    batch_id          bigint      not null,
    expectation       text        not null,
    column_name       text        not null default '',
    severity          text        not null,
    success           boolean     not null,
    element_count     integer     not null,
    unexpected_count  integer     not null,
    run_at            timestamptz not null default now(),
    primary key (stream, query_id, batch_id, expectation, column_name)
);
create index if not exists dq_results_time on monitoring.dq_results (run_at);

-- One row per micro-batch per streaming query.
create table if not exists monitoring.batch_metrics (
    stream          text        not null,
    query_id        text        not null,  -- Spark streaming query id, stable for one checkpoint
    batch_id        bigint      not null,
    rows_in         integer     not null,
    rows_written    integer     not null,
    rows_quarantined integer    not null,
    max_feed_ts     timestamptz,
    avg_feed_lag_s  double precision,
    duration_ms     integer     not null,
    processed_at    timestamptz not null default now(),
    primary key (stream, query_id, batch_id)
);
create index if not exists batch_metrics_time on monitoring.batch_metrics (processed_at);

-- Time between consecutive trains of the same route at the same platform.
create or replace view marts.headways as
select
    stop_id,
    route_id,
    direction,
    trip_uid,
    arrived_at,
    extract(epoch from arrived_at - lag(arrived_at) over w) / 60.0 as headway_min
from raw.train_arrivals
window w as (partition by stop_id, route_id order by arrived_at);

-- How far each route's predictions have slipped, for stops trains have yet to reach
-- in the latest feed. Approximates delay without the static schedule.
create or replace view marts.route_delay_now as
with latest as (
    select max(last_seen_feed_ts) as ts from raw.stop_predictions
)
select
    p.route_id,
    count(*)                                                                   as upcoming_stops,
    count(distinct p.trip_uid)                                                 as trains,
    avg(extract(epoch from p.latest_predicted_arrival - p.first_predicted_arrival)) / 60.0 as avg_slip_min,
    percentile_cont(0.9) within group (
        order by extract(epoch from p.latest_predicted_arrival - p.first_predicted_arrival)
    ) / 60.0                                                                   as p90_slip_min,
    count(*) filter (
        where p.latest_predicted_arrival - p.first_predicted_arrival > interval '5 minutes'
    )                                                                          as stops_over_5min_late
from raw.stop_predictions p, latest
where p.last_seen_feed_ts >= latest.ts - interval '2 minutes'
  and p.latest_predicted_arrival > latest.ts
group by p.route_id;

-- An alert is active while the alerts feed still carries it: it was seen within two
-- minutes of the newest snapshot of any feed, and its active period hasn't ended.
create or replace view marts.active_alerts as
with latest as (
    select greatest(
        (select max(last_seen) from raw.service_alerts),
        (select max(last_seen_feed_ts) from raw.stop_predictions)
    ) as ts
)
select alert_id, route_ids, effect, header_text, active_start, active_end, last_seen
from raw.service_alerts, latest
where last_seen >= latest.ts - interval '2 minutes'
  and (active_end is null or active_end > latest.ts);

create or replace view monitoring.dq_summary as
select
    stream,
    expectation,
    column_name,
    severity,
    count(*)                                   as batches,
    count(*) filter (where not success)        as failed_batches,
    sum(unexpected_count)                      as unexpected_rows,
    sum(element_count)                         as checked_rows,
    max(run_at) filter (where not success)     as last_failure
from monitoring.dq_results
group by 1, 2, 3, 4;
