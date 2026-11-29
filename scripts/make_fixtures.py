"""Generate a synthetic but protocol-faithful sequence of MTA GTFS-realtime snapshots.

The live MTA endpoints need network access, which CI and offline demos don't have. This
script simulates trains running on a handful of routes and writes the snapshots that the
MTA would have served, as real GTFS-realtime protobuf, one directory per poll:

    tests/fixtures/gtfs/000/gtfs-ace.pb, .../000/subway-alerts.pb, ...

Trains run end to end with jittered headways and run times. Some pick up delays, which
push back every later prediction. A signal-problem alert on the A starts three minutes in,
and A trains get extra delays from then on. A few deliberately broken records (a trip with
no route, a malformed stop id, a 1970 arrival time, a vehicle timestamp from the future) are
injected so the data-quality layer has something to catch.

    python scripts/make_fixtures.py --out tests/fixtures/gtfs --snapshots 30
"""

from __future__ import annotations

import argparse
import random
import shutil
from dataclasses import dataclass, field
from pathlib import Path

from google.transit import gtfs_realtime_pb2 as rt

T0 = 1793624400  # 2026-11-02 13:00:00 UTC, a Monday
SERVICE_DATE = "20261102"
POLL_S = 30
DWELL_S = 40  # longer than the poll interval, so every stop is seen as STOPPED_AT at least once

# route -> (feed, stop ids north to south, base headway in seconds)
ROUTES: dict[str, tuple[str, list[str], int]] = {
    "A": ("gtfs-ace", [f"A{n:02d}" for n in (2, 3, 5, 6, 7, 9, 10, 11, 12, 14, 15, 16, 17, 18)], 360),
    "C": ("gtfs-ace", [f"A{n:02d}" for n in (9, 10, 11, 12, 14, 15, 16, 17, 18, 19, 20, 21)], 540),
    "E": ("gtfs-ace", [f"F{n:02d}" for n in (5, 6, 7, 9, 11, 12, 14, 15, 16, 18)], 420),
    "N": ("gtfs-nqrw", [f"R{n:02d}" for n in (1, 3, 4, 5, 6, 8, 9, 11, 13, 14, 15, 16)], 480),
    "Q": ("gtfs-nqrw", [f"D{n:02d}" for n in (13, 14, 15, 16, 17, 18, 19, 20, 21, 22)], 420),
    "R": ("gtfs-nqrw", [f"R{n:02d}" for n in (11, 13, 14, 15, 16, 17, 18, 19, 20, 21, 22)], 480),
    "1": ("gtfs", [f"1{n:02d}" for n in (1, 3, 4, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15)], 300),
    "2": ("gtfs", [f"2{n:02d}" for n in (1, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13)], 420),
    "L": ("gtfs-l", [f"L{n:02d}" for n in (1, 2, 3, 5, 6, 8, 10, 11, 12, 13, 14, 15)], 300),
}
FEEDS = sorted({f for f, _, _ in ROUTES.values()})
ALERT_START = T0 + 180


@dataclass
class Train:
    route: str
    direction: str
    trip_id: str
    stops: list[str]
    planned: list[int]  # planned arrival at each stop
    delays: list[tuple[int, int]] = field(default_factory=list)  # (stop index, seconds added)

    def actual(self, i: int) -> int:
        return self.planned[i] + sum(s for j, s in self.delays if j <= i)

    def predicted(self, i: int, now: int) -> int:
        # A delay only shows up in predictions once the train has reached the stop where it occurred.
        return self.planned[i] + sum(s for j, s in self.delays if j <= i and self.actual(j) <= now)


def build_trains(rng: random.Random, horizon: int) -> list[Train]:
    trains: list[Train] = []
    for route, (_feed, stops_n, headway) in ROUTES.items():
        for direction in ("N", "S"):
            stops = [s + direction for s in (stops_n if direction == "S" else stops_n[::-1])]
            t = T0 - 40 * 60 + rng.randint(0, headway)
            while t < horizon:
                planned, cur = [], t
                for _ in stops:
                    planned.append(cur)
                    cur += DWELL_S + rng.randint(80, 140)
                origin_minutes = (t - (T0 - 13 * 3600)) // 60  # minutes after midnight
                tr = Train(route, direction, f"{origin_minutes * 100:06d}_{route}..{direction}", stops, planned)
                for i in range(1, len(stops)):
                    p = 0.25 if route == "A" and planned[i] >= ALERT_START else 0.04
                    if rng.random() < p:
                        tr.delays.append((i, rng.randint(45, 240)))
                trains.append(tr)
                t += headway + rng.randint(-headway // 4, headway // 4)
    return trains


def snapshot(feed: str, trains: list[Train], now: int, idx: int) -> rt.FeedMessage:
    msg = rt.FeedMessage()
    msg.header.gtfs_realtime_version = "1.0"
    msg.header.timestamp = now
    for tr in trains:
        if ROUTES[tr.route][0] != feed:
            continue
        if tr.planned[0] > now + 300 or tr.actual(len(tr.stops) - 1) + DWELL_S < now:
            continue  # not dispatched within 5 minutes, or already terminated
        reached = [i for i in range(len(tr.stops)) if tr.actual(i) <= now]

        ent = msg.entity.add(id=f"{tr.trip_id}:tu")
        tu = ent.trip_update
        tu.trip.trip_id, tu.trip.start_date, tu.trip.route_id = tr.trip_id, SERVICE_DATE, tr.route
        first_remaining = reached[-1] if reached and now - tr.actual(reached[-1]) < DWELL_S else len(reached)
        for i in range(first_remaining, len(tr.stops)):
            stu = tu.stop_time_update.add(stop_id=tr.stops[i])
            arr = tr.predicted(i, now) if i >= len(reached) else tr.actual(i)
            stu.arrival.time, stu.departure.time = arr, arr + DWELL_S

        if reached:
            i = reached[-1]
            ent = msg.entity.add(id=f"{tr.trip_id}:vp")
            v = ent.vehicle
            v.trip.trip_id, v.trip.start_date, v.trip.route_id = tr.trip_id, SERVICE_DATE, tr.route
            at_stop = now - tr.actual(i) < DWELL_S
            v.current_status = rt.VehiclePosition.STOPPED_AT if at_stop else rt.VehiclePosition.IN_TRANSIT_TO
            v.stop_id = tr.stops[i] if at_stop else tr.stops[min(i + 1, len(tr.stops) - 1)]
            v.current_stop_sequence = i if at_stop else i + 1
            v.timestamp = tr.actual(i)

    inject_defects(feed, msg, idx)
    return msg


def inject_defects(feed: str, msg: rt.FeedMessage, idx: int) -> None:
    tus = [e for e in msg.entity if e.HasField("trip_update") and e.trip_update.stop_time_update]
    vps = [e for e in msg.entity if e.HasField("vehicle")]
    if feed == "gtfs-ace" and idx == 7 and tus:
        tus[0].trip_update.trip.route_id = ""  # trip with no route
    if feed == "gtfs-nqrw" and idx == 12 and tus:
        tus[0].trip_update.stop_time_update[0].stop_id = "R1"  # malformed stop id
    if feed == "gtfs" and idx == 18 and tus:
        tus[-1].trip_update.stop_time_update[-1].arrival.time = 0  # 1970
    if feed == "gtfs-l" and idx == 20 and vps:
        vps[0].vehicle.current_status = rt.VehiclePosition.STOPPED_AT
        vps[0].vehicle.timestamp = msg.header.timestamp + 6 * 3600  # clock skew


def alerts(now: int) -> rt.FeedMessage:
    msg = rt.FeedMessage()
    msg.header.gtfs_realtime_version = "1.0"
    msg.header.timestamp = now
    if now >= ALERT_START:
        a = msg.entity.add(id="lmm:planned_work:synthetic-1").alert
        a.active_period.add(start=ALERT_START)
        a.informed_entity.add(agency_id="MTASBWY", route_id="A")
        a.effect = rt.Alert.SIGNIFICANT_DELAYS
        a.header_text.translation.add(
            language="en", text="[A] trains are running with delays in both directions while we fix a signal problem."
        )
    if now >= T0 + 600:
        a = msg.entity.add(id="lmm:planned_work:synthetic-2").alert
        a.active_period.add(start=T0 + 600, end=T0 + 4 * 3600)
        a.informed_entity.add(agency_id="MTASBWY", route_id="L")
        a.effect = rt.Alert.REDUCED_SERVICE
        a.header_text.translation.add(language="en", text="[L] trains run every 8 minutes while we do track maintenance.")
    return msg


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--out", type=Path, default=Path("tests/fixtures/gtfs"))
    ap.add_argument("--snapshots", type=int, default=30)
    ap.add_argument("--seed", type=int, default=7)
    args = ap.parse_args()

    rng = random.Random(args.seed)
    trains = build_trains(rng, T0 + args.snapshots * POLL_S + 600)
    shutil.rmtree(args.out, ignore_errors=True)
    for idx in range(args.snapshots):
        now = T0 + idx * POLL_S
        d = args.out / f"{idx:03d}"
        d.mkdir(parents=True)
        for feed in FEEDS:
            (d / f"{feed}.pb").write_bytes(snapshot(feed, trains, now, idx).SerializeToString())
        (d / "subway-alerts.pb").write_bytes(alerts(now).SerializeToString())
    print(f"wrote {args.snapshots} snapshots x {len(FEEDS) + 1} feeds to {args.out}")


if __name__ == "__main__":
    main()
