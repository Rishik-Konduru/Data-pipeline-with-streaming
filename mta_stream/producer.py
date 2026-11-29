"""Poll MTA GTFS-realtime feeds and publish their events to Redpanda / Kafka.

    python -m mta_stream.producer                          # live MTA feeds, forever
    python -m mta_stream.producer --replay tests/fixtures/gtfs --backfill --loop
    python -m mta_stream.producer --replay tests/fixtures/gtfs --speed 0     # load once, instantly

Replay mode publishes recorded snapshots in order. By default it shifts every timestamp so
the first snapshot reads as "now", so dashboards show it as live data.
"""

from __future__ import annotations

import argparse
import json
import logging
import signal
import time
from collections.abc import Iterator
from datetime import datetime, timedelta
from pathlib import Path

import requests
from confluent_kafka import KafkaException, Producer
from confluent_kafka.admin import AdminClient, NewTopic
from prometheus_client import Counter, Gauge, Histogram, start_http_server

from . import config, feeds

log = logging.getLogger("mta.producer")

POLLS = Counter("mta_feed_polls_total", "Feed polls", ["feed", "status"])
MESSAGES = Counter("mta_messages_produced_total", "Events produced", ["topic"])
DELIVERY_ERRORS = Counter("mta_delivery_errors_total", "Events Kafka failed to accept", ["topic"])
FEED_AGE = Gauge("mta_feed_age_seconds", "Seconds between the feed's header timestamp and the poll", ["feed"])
ENTITIES = Gauge("mta_feed_entities", "Entities in the latest snapshot", ["feed"])
POLL_LATENCY = Histogram("mta_feed_fetch_seconds", "HTTP fetch time per feed", ["feed"])


def ensure_topics(bootstrap: str, partitions: int = 3) -> None:
    admin = AdminClient({"bootstrap.servers": bootstrap})
    existing = admin.list_topics(timeout=10).topics
    new = [
        NewTopic(t, num_partitions=partitions, replication_factor=1, config={"retention.ms": str(3 * 24 * 3600 * 1000)})
        for t in config.ALL_TOPICS
        if t not in existing
    ]
    for topic, fut in admin.create_topics(new).items() if new else []:
        try:
            fut.result()
            log.info("created topic %s", topic)
        except KafkaException as e:  # created concurrently by another process
            log.info("topic %s: %s", topic, e)


def make_producer(bootstrap: str) -> Producer:
    return Producer(
        {
            "bootstrap.servers": bootstrap,
            "enable.idempotence": True,  # no duplicates from producer retries; implies acks=all
            "compression.type": "lz4",
            "linger.ms": 50,
            "client.id": "mta-gtfs-producer",
        }
    )


def publish(producer: Producer, snap: feeds.Snapshot, ingest_ts: float | None = None) -> int:
    n = 0

    def on_delivery(err, msg):
        if err is not None:
            DELIVERY_ERRORS.labels(msg.topic()).inc()
            log.error("delivery failed for %s: %s", msg.topic(), err)

    for topic, key, event in feeds.events(snap, ingest_ts):
        while True:
            try:
                producer.produce(topic, key=key, value=json.dumps(event, separators=(",", ":")), on_delivery=on_delivery)
                break
            except BufferError:  # local queue full: let librdkafka drain it
                producer.poll(0.5)
        MESSAGES.labels(topic).inc()
        n += 1
    producer.poll(0)
    ENTITIES.labels(snap.feed).set(len(snap.message.entity))
    return n


def live_snapshots(poll_seconds: float, stop) -> Iterator[feeds.Snapshot]:
    session = requests.Session()
    session.headers["User-Agent"] = "mta-streaming-pipeline/1.0"
    last_ts: dict[str, int] = {}
    targets = {**config.SUBWAY_FEEDS, config.ALERTS_FEED[0]: config.ALERTS_FEED[1]}
    while not stop():
        started = time.time()
        for feed, path in targets.items():
            try:
                with POLL_LATENCY.labels(feed).time():
                    snap = feeds.fetch(feed, path, session)
            except Exception as e:  # one bad feed must not stop the others
                POLLS.labels(feed, "error").inc()
                log.warning("fetch %s failed: %s", feed, e)
                continue
            FEED_AGE.labels(feed).set(time.time() - snap.feed_ts)
            if last_ts.get(feed) == snap.feed_ts:
                POLLS.labels(feed, "unchanged").inc()  # MTA hasn't refreshed this feed yet
                continue
            last_ts[feed] = snap.feed_ts
            POLLS.labels(feed, "ok").inc()
            yield snap
        time.sleep(max(0.0, poll_seconds - (time.time() - started)))


def _shift(msg, delta: int, lap: int = 0) -> None:
    """Move every timestamp in a snapshot by delta seconds. Laps after the first also move
    trip start dates, so a looped replay produces new trips instead of repeating old ones."""
    msg.header.timestamp += delta
    for ent in msg.entity:
        trip = None
        if ent.HasField("trip_update"):
            trip = ent.trip_update.trip
            for s in ent.trip_update.stop_time_update:
                for ev in (s.arrival, s.departure):
                    if ev.time:  # keep deliberately broken zero timestamps broken
                        ev.time += delta
        if ent.HasField("vehicle"):
            trip = ent.vehicle.trip
            if ent.vehicle.timestamp:
                ent.vehicle.timestamp += delta
        if trip is not None and lap and trip.start_date:
            d = datetime.strptime(trip.start_date, "%Y%m%d") + timedelta(days=lap)
            trip.start_date = d.strftime("%Y%m%d")
        if ent.HasField("alert"):
            for p in ent.alert.active_period:
                p.start += delta if p.start else 0
                p.end += delta if p.end else 0


def replay_snapshots(
    root: Path, speed: float, rebase: bool, loop: bool, stop, backfill: bool = False
) -> Iterator[feeds.Snapshot]:
    dirs = sorted(p for p in root.iterdir() if p.is_dir())
    if not dirs:
        raise SystemExit(f"no snapshot directories under {root}")
    first_ts = min(feeds.parse(f.stem, f.read_bytes()).feed_ts for f in dirs[0].glob("*.pb"))
    last_ts = max(feeds.parse(f.stem, f.read_bytes()).feed_ts for f in dirs[-1].glob("*.pb"))
    duration = last_ts - first_ts
    # Rebasing never stamps data in the future. At speed 1 the first snapshot reads "now"; at
    # speed 0 (instant backfill) the last one does. In between, the replay ends at "now".
    # With backfill, the first lap is instant and later laps run at the given speed.
    behind = duration if speed == 0 or backfill else duration * max(0.0, 1 - 1 / speed)
    offset = int(time.time() - first_ts - behind) if rebase else 0
    # Keep minute alignment (the fixtures start on a minute and a lap lasts whole minutes), so
    # the last snapshot of one lap and the first of the next never share a 1-minute window.
    offset -= offset % 60
    lap = 0
    while not stop():
        prev = None
        for d in dirs:
            snaps = [feeds.parse(f.stem, f.read_bytes()) for f in sorted(d.glob("*.pb"))]
            ts = max(s.feed_ts for s in snaps)
            if prev is not None and speed > 0 and not (backfill and lap == 0):
                time.sleep(max(0.0, (ts - prev) / speed))
            prev = ts
            for s in snaps:
                _shift(s.message, offset, lap)
                s = feeds.Snapshot(s.feed, s.feed_ts + offset, s.message)
                POLLS.labels(s.feed, "ok").inc()
                FEED_AGE.labels(s.feed).set(max(0.0, time.time() - s.feed_ts))
                yield s
            if stop():
                return
        if not loop:
            return
        lap += 1
        offset += duration + 30  # the next lap carries on the timeline
        if backfill and lap == 1:
            time.sleep(30 / speed)  # first live snapshot is stamped 30 s after the backfill's last


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--bootstrap", default=config.KAFKA_BOOTSTRAP)
    ap.add_argument("--poll-seconds", type=float, default=config.POLL_SECONDS)
    ap.add_argument("--replay", type=Path, help="directory of recorded snapshots instead of the live API")
    ap.add_argument("--speed", type=float, default=1.0, help="replay speed multiplier; 0 = as fast as possible")
    ap.add_argument("--no-rebase", action="store_true", help="replay with the recorded timestamps")
    ap.add_argument("--loop", action="store_true", help="replay forever")
    ap.add_argument("--backfill", action="store_true", help="publish the first lap instantly, ending now")
    ap.add_argument("--metrics-port", type=int, default=8000, help="Prometheus /metrics port; 0 disables")
    args = ap.parse_args()
    if args.loop and not 0 < args.speed <= 1:
        ap.error("--loop needs 0 < --speed <= 1, or the replayed timeline runs ahead of the clock")
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")

    stopping = False

    def _stop(*_):
        nonlocal stopping
        stopping = True

    signal.signal(signal.SIGTERM, _stop)
    signal.signal(signal.SIGINT, _stop)

    if args.metrics_port:
        start_http_server(args.metrics_port)
    ensure_topics(args.bootstrap)
    producer = make_producer(args.bootstrap)

    source = (
        replay_snapshots(args.replay, args.speed, not args.no_rebase, args.loop, lambda: stopping, args.backfill)
        if args.replay
        else live_snapshots(args.poll_seconds, lambda: stopping)
    )
    total = 0
    for snap in source:
        # Replayed snapshots get a simulated 2 s fetch delay, so feed lag doesn't depend on replay speed.
        n = publish(producer, snap, ingest_ts=snap.feed_ts + 2.0 if args.replay else None)
        total += n
        log.info("%s @%d: %d events", snap.feed, snap.feed_ts, n)
    remaining = producer.flush(30)
    log.info("done: %d events produced, %d undelivered", total, remaining)
    if remaining:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
