"""Spark transformations on static DataFrames shaped like the Kafka source."""

import json

from pyspark.sql import Row

from mta_stream import config, feeds, stream_job


def _kafka_df(spark, fixtures_dir, topic, snapshots=range(0, 4)):
    rows = []
    for i in snapshots:
        for f in sorted((fixtures_dir / f"{i:03d}").glob("*.pb")):
            s = feeds.parse(f.stem, f.read_bytes())
            rows += [Row(value=bytearray(json.dumps(e).encode())) for t, _, e in feeds.events(s, s.feed_ts + 2) if t == topic]
    return spark.createDataFrame(rows)


def test_parse_adds_feed_time_and_lag(spark, fixtures_dir):
    df = stream_job.parse(_kafka_df(spark, fixtures_dir, config.TOPIC_TRIP_UPDATES), stream_job.TRIP_UPDATE)
    r = df.select("feed_ts", "feed_time", "feed_lag_s", "route_id").first()
    assert r.feed_lag_s == 2.0
    assert int(r.feed_time.timestamp()) == r.feed_ts
    assert df.where("trip_uid is null").count() == 0


def test_stop_predictions_explodes_one_row_per_stop(spark, fixtures_dir):
    trips = stream_job.parse(_kafka_df(spark, fixtures_dir, config.TOPIC_TRIP_UPDATES), stream_job.TRIP_UPDATE)
    preds = stream_job.stop_predictions(trips)
    expected = trips.selectExpr("sum(size(stop_time_updates))").first()[0]
    assert preds.count() == expected
    r = preds.where("arrival_ts is not null").first()
    assert r.direction == r.stop_id[-1]
    assert r.arrival_offset_s == r.arrival_ts - r.feed_ts


def test_arrival_reports_keep_only_stopped_trains(spark, fixtures_dir):
    pos = stream_job.parse(_kafka_df(spark, fixtures_dir, config.TOPIC_VEHICLE_POSITIONS), stream_job.VEHICLE_POSITION)
    arr = stream_job.arrival_reports(pos)
    stopped = pos.where("current_status = 'STOPPED_AT'").count()
    assert 0 < arr.count() == stopped < pos.count()
    assert "event_offset_s" in arr.columns


def test_route_activity_windows(spark, fixtures_dir):
    pos = stream_job.parse(_kafka_df(spark, fixtures_dir, config.TOPIC_VEHICLE_POSITIONS), stream_job.VEHICLE_POSITION)
    act = stream_job.route_activity(pos).collect()
    # 4 snapshots, 30 s apart, starting on a minute boundary: 2 windows x 9 routes
    assert len({r.window_start for r in act}) == 2
    assert {r.route_id for r in act} == {"A", "C", "E", "N", "Q", "R", "1", "2", "L"}
    a = next(r for r in act if r.route_id == "A" and r.window_start == min(x.window_start for x in act))
    # two snapshots per minute: each train is seen once or twice (trains start and finish mid-minute)
    assert a.active_trains <= a.position_updates <= 2 * a.active_trains
    assert a.avg_feed_lag_s == 2.0
