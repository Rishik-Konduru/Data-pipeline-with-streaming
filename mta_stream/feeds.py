"""Fetch MTA GTFS-realtime feeds and flatten them into JSON-ready events.

A GTFS-realtime feed is one protobuf snapshot of the whole system. Each poll
produces three kinds of event, one Kafka topic each:

* trip update: one per trip, carrying its predicted arrival at every remaining stop
* vehicle position: one per trip with a train on the road (MTA subway positions are
  stop-based: a stop id and STOPPED_AT / INCOMING_AT / IN_TRANSIT_TO, no lat/lon)
* alert: one per service alert, from the separate alerts feed
"""

from __future__ import annotations

import time
from collections.abc import Iterator
from dataclasses import dataclass

import requests
from google.transit import gtfs_realtime_pb2

from . import config

VEHICLE_STATUS = {0: "INCOMING_AT", 1: "STOPPED_AT", 2: "IN_TRANSIT_TO"}


@dataclass(frozen=True)
class Snapshot:
    feed: str
    feed_ts: int  # header timestamp, epoch seconds
    message: gtfs_realtime_pb2.FeedMessage


def parse(feed: str, payload: bytes) -> Snapshot:
    msg = gtfs_realtime_pb2.FeedMessage()
    msg.ParseFromString(payload)
    return Snapshot(feed=feed, feed_ts=int(msg.header.timestamp), message=msg)


def fetch(feed: str, path: str, session: requests.Session, timeout: float = 10.0) -> Snapshot:
    resp = session.get(config.MTA_BASE + path, timeout=timeout)
    resp.raise_for_status()
    return parse(feed, resp.content)


def _trip_uid(trip) -> str:
    # MTA trip ids repeat every service day, so the start date is part of the key.
    return f"{trip.start_date}:{trip.trip_id}"


def _direction(stop_id: str) -> str | None:
    # Platform stop ids end in N or S (e.g. A27N); the GTFS direction_id is not populated.
    return stop_id[-1] if stop_id[-1:] in ("N", "S") else None


def _text(translated) -> str | None:
    for t in translated.translation:
        if not t.language or t.language == "en":
            return t.text
    return None


def events(snap: Snapshot, ingest_ts: float | None = None) -> Iterator[tuple[str, str, dict]]:
    """Yield (topic, key, event) for every entity in a snapshot."""
    ingest_ts = round(ingest_ts if ingest_ts is not None else time.time(), 3)
    base = {"feed": snap.feed, "feed_ts": snap.feed_ts, "ingest_ts": ingest_ts}

    for ent in snap.message.entity:
        if ent.HasField("trip_update"):
            tu = ent.trip_update
            stus = [
                {
                    "stop_id": s.stop_id,
                    "arrival_ts": s.arrival.time if s.HasField("arrival") else None,
                    "departure_ts": s.departure.time if s.HasField("departure") else None,
                }
                for s in tu.stop_time_update
            ]
            first_stop = stus[0]["stop_id"] if stus else ""
            yield config.TOPIC_TRIP_UPDATES, _trip_uid(tu.trip), {
                **base,
                "trip_uid": _trip_uid(tu.trip),
                "trip_id": tu.trip.trip_id,
                "start_date": tu.trip.start_date,
                "route_id": tu.trip.route_id,
                "direction": _direction(first_stop),
                "stop_time_updates": stus,
            }

        if ent.HasField("vehicle"):
            v = ent.vehicle
            yield config.TOPIC_VEHICLE_POSITIONS, _trip_uid(v.trip), {
                **base,
                "trip_uid": _trip_uid(v.trip),
                "trip_id": v.trip.trip_id,
                "start_date": v.trip.start_date,
                "route_id": v.trip.route_id,
                "stop_id": v.stop_id,
                "direction": _direction(v.stop_id),
                "current_status": VEHICLE_STATUS.get(v.current_status, str(v.current_status)),
                "current_stop_sequence": v.current_stop_sequence,
                "event_ts": v.timestamp or snap.feed_ts,
            }

        if ent.HasField("alert"):
            a = ent.alert
            yield config.TOPIC_ALERTS, ent.id, {
                **base,
                "alert_id": ent.id,
                "route_ids": sorted({ie.route_id for ie in a.informed_entity if ie.route_id}),
                "effect": gtfs_realtime_pb2.Alert.Effect.Name(a.effect),
                "header_text": _text(a.header_text),
                "active_start": a.active_period[0].start if a.active_period else None,
                "active_end": (a.active_period[0].end or None) if a.active_period else None,
            }
