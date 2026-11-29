"""Postgres writes for the streaming job.

Spark's foreachBatch is at-least-once: after a crash, the last micro-batch is replayed with
the same batch id. Each batch is written in one transaction that also records
(stream, query_id, batch_id) in monitoring.batch_metrics, and a batch already recorded
there is skipped. Data tables also use primary keys with ON CONFLICT, so a replay changes
nothing. query_id comes from the Spark checkpoint, so a new checkpoint (batch ids reset to
0) is never mistaken for a replay.

    python -m mta_stream.sink --init     # apply sql/00_schema.sql
"""

from __future__ import annotations

import argparse
import json
import math
from collections.abc import Iterable, Sequence
from datetime import UTC, datetime
from pathlib import Path

import pandas as pd
import psycopg

from . import config
from .quality import CheckResult

SCHEMA_SQL = Path(__file__).resolve().parent.parent / "sql" / "00_schema.sql"


def connect(url: str | None = None) -> psycopg.Connection:
    return psycopg.connect(url or config.DATABASE_URL)


def init_schema(url: str | None = None) -> None:
    with connect(url) as conn:
        conn.execute(SCHEMA_SQL.read_text())


def _py(v):
    """pandas/numpy scalars -> values psycopg can COPY."""
    if v is None or (isinstance(v, float) and math.isnan(v)) or v is pd.NaT:
        return None
    if isinstance(v, pd.Timestamp):
        return v.to_pydatetime()
    if hasattr(v, "item"):  # numpy scalar
        return v.item()
    return v


def _ts(epoch) -> datetime | None:
    epoch = _py(epoch)
    return None if epoch is None else datetime.fromtimestamp(float(epoch), UTC)


def _copy(cur: psycopg.Cursor, table: str, columns: Sequence[str], rows: Iterable[Sequence]) -> None:
    with cur.copy(f"copy {table} ({', '.join(columns)}) from stdin") as cp:
        for row in rows:
            cp.write_row([_py(v) for v in row])


def already_committed(cur: psycopg.Cursor, stream: str, query_id: str, batch_id: int) -> bool:
    cur.execute(
        "select 1 from monitoring.batch_metrics where stream = %s and query_id = %s and batch_id = %s",
        (stream, query_id, batch_id),
    )
    return cur.fetchone() is not None


# ---------------------------------------------------------------- data tables


def upsert_stop_predictions(cur: psycopg.Cursor, df: pd.DataFrame) -> int:
    if df.empty:
        return 0
    # A micro-batch can hold several snapshots of the same trip. Collapse them to one row per
    # key that keeps both ends (ON CONFLICT can't touch the same row twice in one statement).
    g = df.sort_values("feed_ts").groupby(["trip_uid", "stop_id"], sort=False)
    agg = g.agg(
        route_id=("route_id", "last"), direction=("direction", "last"), feed=("feed", "last"),
        first_arrival=("arrival_ts", "first"), latest_arrival=("arrival_ts", "last"),
        first_seen=("feed_ts", "first"), last_seen=("feed_ts", "last"), n=("feed_ts", "size"),
    ).reset_index()
    cur.execute(
        "create temp table tmp_sp (trip_uid text, stop_id text, route_id text, direction text, feed text,"
        " first_arrival timestamptz, latest_arrival timestamptz, first_seen timestamptz, last_seen timestamptz,"
        " n int) on commit drop"
    )
    _copy(
        cur, "tmp_sp",
        ["trip_uid", "stop_id", "route_id", "direction", "feed", "first_arrival", "latest_arrival", "first_seen",
         "last_seen", "n"],
        ((r.trip_uid, r.stop_id, r.route_id, r.direction, r.feed, _ts(r.first_arrival), _ts(r.latest_arrival),
          _ts(r.first_seen), _ts(r.last_seen), r.n) for r in agg.itertuples()),
    )
    cur.execute(
        """
        insert into raw.stop_predictions as p (trip_uid, stop_id, route_id, direction, feed,
            first_predicted_arrival, latest_predicted_arrival, first_seen_feed_ts, last_seen_feed_ts, update_count)
        select trip_uid, stop_id, route_id, direction, feed, first_arrival, latest_arrival, first_seen, last_seen, n
        from tmp_sp
        on conflict (trip_uid, stop_id) do update set
            latest_predicted_arrival = excluded.latest_predicted_arrival,
            last_seen_feed_ts        = excluded.last_seen_feed_ts,
            update_count             = p.update_count + excluded.update_count
        where excluded.last_seen_feed_ts > p.last_seen_feed_ts
        """
    )
    return len(agg)


def insert_arrivals(cur: psycopg.Cursor, df: pd.DataFrame) -> int:
    if df.empty:
        return 0
    df = df.sort_values("event_ts").drop_duplicates(["trip_uid", "stop_id"], keep="first")
    cur.execute(
        "create temp table tmp_arr (trip_uid text, stop_id text, route_id text, direction text, feed text,"
        " arrived_at timestamptz, feed_ts timestamptz, ingested_at timestamptz) on commit drop"
    )
    cols = ["trip_uid", "stop_id", "route_id", "direction", "feed", "arrived_at", "feed_ts", "ingested_at"]
    _copy(
        cur, "tmp_arr", cols,
        ((r.trip_uid, r.stop_id, r.route_id, r.direction, r.feed, _ts(r.event_ts), _ts(r.feed_ts), _ts(r.ingest_ts))
         for r in df.itertuples()),
    )
    cur.execute(
        f"insert into raw.train_arrivals ({', '.join(cols)}) select {', '.join(cols)} from tmp_arr"
        " on conflict (trip_uid, stop_id) do nothing"
    )
    return cur.rowcount


def upsert_alerts(cur: psycopg.Cursor, df: pd.DataFrame) -> int:
    if df.empty:
        return 0
    df = df.sort_values("feed_ts").drop_duplicates("alert_id", keep="last")
    for r in df.itertuples():
        cur.execute(
            """
            insert into raw.service_alerts as a
                (alert_id, route_ids, effect, header_text, active_start, active_end, first_seen, last_seen)
            values (%s, %s, %s, %s, %s, %s, %s, %s)
            on conflict (alert_id) do update set
                route_ids = excluded.route_ids, effect = excluded.effect, header_text = excluded.header_text,
                active_start = excluded.active_start, active_end = excluded.active_end,
                last_seen = greatest(a.last_seen, excluded.last_seen)
            """,
            (r.alert_id, list(r.route_ids), r.effect, r.header_text, _ts(r.active_start), _ts(r.active_end),
             _ts(r.feed_ts), _ts(r.feed_ts)),
        )
    return len(df)


def upsert_route_activity(cur: psycopg.Cursor, df: pd.DataFrame) -> int:
    if df.empty:
        return 0
    cols = ["window_start", "route_id", "active_trains", "position_updates", "stopped_reports",
            "avg_feed_lag_s", "max_feed_lag_s"]
    cur.execute(
        "create temp table tmp_ra (window_start timestamptz, route_id text, active_trains int, position_updates int,"
        " stopped_reports int, avg_feed_lag_s float8, max_feed_lag_s float8) on commit drop"
    )
    _copy(cur, "tmp_ra", cols, df[cols].itertuples(index=False))
    # Update mode emits the window's full running aggregate, so it replaces what is stored.
    cur.execute(
        f"""
        insert into marts.route_activity_1m ({', '.join(cols)}) select {', '.join(cols)} from tmp_ra
        on conflict (window_start, route_id) do update set
            active_trains = excluded.active_trains, position_updates = excluded.position_updates,
            stopped_reports = excluded.stopped_reports, avg_feed_lag_s = excluded.avg_feed_lag_s,
            max_feed_lag_s = excluded.max_feed_lag_s, updated_at = now()
        """
    )
    return len(df)


# ---------------------------------------------------------------- quality + monitoring


def write_quarantine(cur: psycopg.Cursor, stream: str, query_id: str, batch_id: int, invalid: pd.DataFrame) -> int:
    if invalid.empty:
        return 0
    rows = []
    for rec in invalid.to_dict(orient="records"):
        checks = rec.pop("failed_checks")
        rows.append((stream, query_id, batch_id, list(checks), json.dumps({k: _py(v) for k, v in rec.items()}, default=str)))
    _copy(cur, "quarantine.records", ["stream", "query_id", "batch_id", "failed_checks", "record"], rows)
    return len(rows)


def write_checks(cur: psycopg.Cursor, stream: str, query_id: str, batch_id: int, checks: list[CheckResult]) -> None:
    cur.executemany(
        """
        insert into monitoring.dq_results (stream, query_id, batch_id, expectation, column_name, severity,
            success, element_count, unexpected_count)
        values (%s, %s, %s, %s, %s, %s, %s, %s, %s) on conflict do nothing
        """,
        [(stream, query_id, batch_id, c.expectation, c.column, c.severity, c.success, c.element_count,
          c.unexpected_count) for c in checks],
    )


def write_batch_metrics(cur: psycopg.Cursor, stream: str, query_id: str, batch_id: int, *, rows_in: int,
                        rows_written: int, rows_quarantined: int, max_feed_ts, avg_feed_lag_s, duration_ms: int) -> None:
    cur.execute(
        """
        insert into monitoring.batch_metrics (stream, query_id, batch_id, rows_in, rows_written, rows_quarantined,
            max_feed_ts, avg_feed_lag_s, duration_ms)
        values (%s, %s, %s, %s, %s, %s, %s, %s, %s)
        """,
        (stream, query_id, batch_id, rows_in, rows_written, rows_quarantined, _ts(max_feed_ts),
         _py(avg_feed_lag_s), duration_ms),
    )


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--init", action="store_true", help="create schemas, tables and views")
    ap.add_argument("--url", default=config.DATABASE_URL)
    args = ap.parse_args()
    if args.init:
        init_schema(args.url)
        print("schema applied")


if __name__ == "__main__":
    main()
