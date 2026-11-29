from collections import Counter

from google.transit import gtfs_realtime_pb2 as rt

from mta_stream import config, feeds


def _snap(fixtures_dir, idx: int, feed: str) -> feeds.Snapshot:
    return feeds.parse(feed, (fixtures_dir / f"{idx:03d}" / f"{feed}.pb").read_bytes())


def test_parse_reads_header_timestamp(fixtures_dir):
    s = _snap(fixtures_dir, 0, "gtfs-ace")
    assert s.feed == "gtfs-ace"
    assert s.feed_ts == 1793624400


def test_events_cover_every_entity_kind(fixtures_dir):
    s = _snap(fixtures_dir, 10, "gtfs-ace")
    topics = Counter(t for t, _, _ in feeds.events(s, ingest_ts=s.feed_ts + 1))
    assert topics[config.TOPIC_TRIP_UPDATES] > 0
    assert topics[config.TOPIC_VEHICLE_POSITIONS] > 0


def test_trip_update_event_shape(fixtures_dir):
    s = _snap(fixtures_dir, 10, "gtfs-nqrw")
    topic, key, ev = next(e for e in feeds.events(s, ingest_ts=123.0) if e[0] == config.TOPIC_TRIP_UPDATES)
    assert key == ev["trip_uid"] == f"{ev['start_date']}:{ev['trip_id']}"
    assert ev["ingest_ts"] == 123.0 and ev["feed_ts"] == s.feed_ts
    assert ev["direction"] in ("N", "S")
    stu = ev["stop_time_updates"][0]
    assert set(stu) == {"stop_id", "arrival_ts", "departure_ts"}
    assert stu["arrival_ts"] > 0


def test_vehicle_position_status_names(fixtures_dir):
    s = _snap(fixtures_dir, 10, "gtfs")
    statuses = {ev["current_status"] for t, _, ev in feeds.events(s) if t == config.TOPIC_VEHICLE_POSITIONS}
    assert statuses <= {"STOPPED_AT", "IN_TRANSIT_TO", "INCOMING_AT"}
    assert "STOPPED_AT" in statuses


def test_alert_event(fixtures_dir):
    s = _snap(fixtures_dir, 29, "subway-alerts")
    alerts = {ev["alert_id"]: ev for t, _, ev in feeds.events(s) if t == config.TOPIC_ALERTS}
    a = alerts["lmm:planned_work:synthetic-1"]
    assert a["route_ids"] == ["A"]
    assert a["effect"] == "SIGNIFICANT_DELAYS"
    assert a["header_text"].startswith("[A]")
    assert a["active_end"] is None


def test_direction_from_stop_suffix():
    msg = rt.FeedMessage()
    msg.header.gtfs_realtime_version, msg.header.timestamp = "1.0", 100
    v = msg.entity.add(id="1").vehicle
    v.trip.trip_id, v.trip.start_date, v.trip.route_id, v.stop_id = "t", "20260101", "Q", "D14"
    (ev,) = [e for _, _, e in feeds.events(feeds.Snapshot("x", 100, msg))]
    assert ev["direction"] is None
    assert ev["event_ts"] == 100  # no vehicle timestamp: falls back to the feed's
