"""End to end: fixtures -> producer -> Redpanda -> Spark -> Great Expectations -> Postgres.

Needs Redpanda and Postgres (docker compose up -d redpanda postgres). Uses its own topics
(a random TOPIC_PREFIX) and its own database (mta_it), so a running stack is not touched.

    pytest -m integration
"""

from __future__ import annotations

import os
import subprocess
import sys
import uuid
from pathlib import Path

import psycopg
import pytest

pytestmark = pytest.mark.integration

ROOT = Path(__file__).resolve().parent.parent
ADMIN_URL = os.environ.get("DATABASE_URL", "postgresql://mta:mta@localhost:5433/mta")
TEST_DB = "mta_it"
TEST_URL = ADMIN_URL.rsplit("/", 1)[0] + f"/{TEST_DB}"


def _run(module: str, *args: str, env: dict) -> None:
    proc = subprocess.run([sys.executable, "-m", module, *args], cwd=ROOT, env=env, capture_output=True, text=True,
                          timeout=600)
    assert proc.returncode == 0, f"{module} failed:\n{proc.stdout[-3000:]}\n{proc.stderr[-5000:]}"


def _q(sql: str):
    with psycopg.connect(TEST_URL) as conn:
        return conn.execute(sql).fetchall()


@pytest.fixture(scope="module")
def pipeline(tmp_path_factory, fixtures_dir):
    with psycopg.connect(ADMIN_URL, autocommit=True) as conn:
        conn.execute(f"drop database if exists {TEST_DB}")
        conn.execute(f"create database {TEST_DB}")
    env = {
        **os.environ,
        "DATABASE_URL": TEST_URL,
        "TOPIC_PREFIX": f"it{uuid.uuid4().hex[:8]}",
        "CHECKPOINT_DIR": str(tmp_path_factory.mktemp("checkpoints")),
    }
    _run("mta_stream.producer", "--replay", str(fixtures_dir), "--speed", "0", "--no-rebase", "--metrics-port", "0",
         env=env)
    _run("mta_stream.stream_job", "--available-now", env=env)
    return env


def test_every_stream_loaded(pipeline):
    (counts,) = _q("""
        select (select count(*) from raw.stop_predictions), (select count(*) from raw.train_arrivals),
               (select count(*) from raw.service_alerts), (select count(*) from marts.route_activity_1m)
    """)
    predictions, arrivals, alerts, windows = counts
    assert predictions > 1000
    assert arrivals > 400
    assert alerts == 2
    assert windows == 15 * 9  # 15 minutes of snapshots x 9 routes


def test_injected_defects_are_quarantined(pipeline):
    rows = _q("""
        select stream, failed_checks, record->>'route_id', record->>'stop_id'
        from quarantine.records order by stream, failed_checks
    """)
    got = sorted((s, tuple(c)) for s, c, _, _ in rows)
    assert got == sorted([
        ("stop_predictions", ("be_in_set:route_id",)),        # trip with no route (all its stops)
        ("stop_predictions", ("be_in_set:route_id",)),
        ("stop_predictions", ("match_regex:stop_id",)),       # stop id "R1"
        ("stop_predictions", ("be_between:arrival_offset_s",)),  # 1970 arrival
        ("train_arrivals", ("be_between:event_offset_s",)),   # vehicle clock 6 h ahead
    ])


def test_metrics_match_tables(pipeline):
    ((written, quarantined),) = _q("""
        select sum(rows_written), sum(rows_quarantined) from monitoring.batch_metrics where stream = 'train_arrivals'
    """)
    ((arrivals,),) = _q("select count(*) from raw.train_arrivals")
    assert written == arrivals and quarantined == 1
    ((failed,),) = _q("select count(*) from monitoring.dq_results where not success and severity = 'error'")
    assert failed >= 4


def test_marts_tell_the_fixture_story(pipeline):
    routes = _q("select route_id from marts.route_delay_now order by avg_slip_min desc")
    assert routes[0] == ("A",)  # the A has a signal problem from minute 3 on
    ((median,),) = _q("""
        select percentile_cont(0.5) within group (order by headway_min) from marts.headways where headway_min is not null
    """)
    assert 3 < median < 10
    assert _q("select array_agg(alert_id order by alert_id) from marts.active_alerts")[0][0] == [
        "lmm:planned_work:synthetic-1", "lmm:planned_work:synthetic-2"]


def test_rerun_is_a_no_op(pipeline):
    before = _q("select count(*), sum(rows_written) from monitoring.batch_metrics")
    tables = _q("select (select count(*) from raw.train_arrivals), (select sum(update_count) from raw.stop_predictions)")
    _run("mta_stream.stream_job", "--available-now", env=pipeline)
    assert _q("select count(*), sum(rows_written) from monitoring.batch_metrics") == before
    assert _q("select (select count(*) from raw.train_arrivals), (select sum(update_count) from raw.stop_predictions)") == tables


def test_replayed_batch_is_skipped(pipeline, spark, monkeypatch):
    """A batch id Spark replays after a crash must not be written twice."""
    from mta_stream import sink, stream_job

    monkeypatch.setattr(sink.config, "DATABASE_URL", TEST_URL)
    cp = Path(pipeline["CHECKPOINT_DIR"]) / "service_alerts"
    df = spark.createDataFrame(
        [("x", 1793625000, 1793625002.0, "dup-alert", ["A"], "OTHER_EFFECT", "text", None, None, 2.0)],
        "feed string, feed_ts long, ingest_ts double, alert_id string, route_ids array<string>, effect string,"
        " header_text string, active_start long, active_end long, feed_lag_s double",
    )
    stream_job.batch_writer("service_alerts", cp, sink.upsert_alerts)(df, 0)  # batch 0 was committed by the run
    assert _q("select count(*) from raw.service_alerts where alert_id = 'dup-alert'") == [(0,)]
