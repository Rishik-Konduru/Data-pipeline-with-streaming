"""Smoke-test a running docker compose stack: data arrives, and every Grafana panel works.

    python scripts/smoke_test.py --timeout 300

Waits until the warehouse holds arrivals, predictions and windows, then checks both
Grafana datasources and runs every panel query of every provisioned dashboard through
Grafana's query API. Standard library only, so it runs on a bare CI runner.
"""

from __future__ import annotations

import argparse
import base64
import json
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path

DASHBOARDS = Path(__file__).resolve().parent.parent / "grafana" / "dashboards"
# Panels that must return rows once data is flowing (others, like quarantine tables, may be empty).
MUST_HAVE_DATA = {
    "Trains in service", "Median headway", "Trains in service by route", "Prediction slip by route, now",
    "Rows written (window)", "Rows per minute by stream", "Events/s into Redpanda",
}


def call(base: str, path: str, auth: str, body: dict | None = None) -> dict:
    req = urllib.request.Request(
        base + path,
        data=json.dumps(body).encode() if body is not None else None,
        headers={"Content-Type": "application/json", "Authorization": "Basic " + auth},
    )
    with urllib.request.urlopen(req, timeout=30) as resp:
        return json.load(resp)


def rows(result: dict) -> int:
    return sum(len(f["data"]["values"][0]) if f["data"]["values"] else 0 for f in result.get("frames", []))


def query(base: str, auth: str, target: dict) -> dict:
    q = {**target, "intervalMs": 15000, "maxDataPoints": 500}
    return call(base, "/api/ds/query", auth, {"queries": [q], "from": "now-1h", "to": "now"})["results"][target["refId"]]


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--grafana", default="http://localhost:3000")
    ap.add_argument("--user", default="admin:admin")
    ap.add_argument("--timeout", type=int, default=300)
    args = ap.parse_args()
    auth = base64.b64encode(args.user.encode()).decode()

    probe = {"refId": "A", "datasource": {"type": "grafana-postgresql-datasource", "uid": "mta-pg"}, "format": "table",
             "rawQuery": True, "rawSql": "select (select count(*) from raw.train_arrivals) * (select count(*) from "
             "raw.stop_predictions) * (select count(*) from marts.route_activity_1m) as n"}
    deadline = time.time() + args.timeout
    while True:
        try:
            r = query(args.grafana, auth, probe)
            n = r["frames"][0]["data"]["values"][0][0] if not r.get("error") else 0
        except (urllib.error.URLError, KeyError, IndexError, ConnectionError) as e:
            n, r = 0, {"error": str(e)}
        if n:
            print("data is flowing")
            break
        if time.time() > deadline:
            print(f"no data after {args.timeout}s: {r.get('error', 'tables still empty')}")
            return 1
        time.sleep(5)

    failures = []
    for uid in ("mta-pg", "prom"):
        health = call(args.grafana, f"/api/datasources/uid/{uid}/health", auth)
        print(f"datasource {uid}: {health['status']}")
        if health["status"] != "OK":
            failures.append(f"datasource {uid}: {health.get('message')}")

    provisioned = {d["uid"] for d in call(args.grafana, "/api/search?tag=mta", auth)}
    for path in sorted(DASHBOARDS.glob("*.json")):
        dash = json.loads(path.read_text())
        if dash["uid"] not in provisioned:
            failures.append(f"dashboard {dash['uid']} not provisioned")
        for panel in dash["panels"]:
            for target in panel.get("targets", []):
                # Prometheus needs a couple of scrapes before rates exist.
                for _ in range(12):
                    res = query(args.grafana, auth, target)
                    if res.get("error") or rows(res) or panel["title"] not in MUST_HAVE_DATA:
                        break
                    time.sleep(10)
                status = "ERROR" if res.get("error") else ("empty" if not rows(res) else "ok")
                print(f"{status:5} {dash['uid']:13} {panel['title']}")
                if res.get("error"):
                    failures.append(f"{panel['title']}: {res['error']}")
                elif not rows(res) and panel["title"] in MUST_HAVE_DATA:
                    failures.append(f"{panel['title']}: no data")
    for f in failures:
        print("FAIL", f)
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main())
