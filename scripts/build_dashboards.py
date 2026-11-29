"""Generate the Grafana dashboards. Edit panels here, then regenerate:

python scripts/build_dashboards.py grafana/dashboards
"""

import itertools
import json
import sys

PG = {"type": "grafana-postgresql-datasource", "uid": "mta-pg"}
PROM = {"type": "prometheus", "uid": "prom"}
_ids = itertools.count(1)


def nid() -> int:
    return next(_ids)


def sql(raw, fmt="time_series", ref="A"):
    return {
        "refId": ref,
        "datasource": PG,
        "rawSql": raw.strip(),
        "format": fmt,
        "rawQuery": True,
        "editorMode": "code",
    }


def prom(expr, legend, ref="A"):
    return {"refId": ref, "datasource": PROM, "expr": expr, "legendFormat": legend, "editorMode": "code"}


def stat(title, q, x, y, w=4, h=4, unit=None, decimals=None, thresholds=None, desc=None, color_mode="value"):
    d = {"unit": unit or "none"}
    if decimals is not None:
        d["decimals"] = decimals
    d["thresholds"] = {"mode": "absolute", "steps": thresholds or [{"color": "blue", "value": None}]}
    d["color"] = {"mode": "thresholds"}
    return {
        "id": nid(),
        "type": "stat",
        "title": title,
        "description": desc or "",
        "datasource": q["datasource"],
        "gridPos": {"x": x, "y": y, "w": w, "h": h},
        "targets": [q],
        "fieldConfig": {"defaults": d, "overrides": []},
        "options": {
            "reduceOptions": {"calcs": ["lastNotNull"], "fields": "", "values": False},
            "colorMode": color_mode,
            "graphMode": "none",
            "textMode": "value",
            "justifyMode": "center",
        },
    }


def ts(title, targets, x, y, w=12, h=8, unit="none", desc="", draw="line", stack=False, decimals=None, fill=None):
    d = {
        "unit": unit,
        "custom": {
            "drawStyle": draw,
            "lineWidth": 2,
            "fillOpacity": fill if fill is not None else (10 if draw == "line" else 80),
            "showPoints": "never",
            "spanNulls": True,
            "stacking": {"mode": "normal" if stack else "none", "group": "A"},
        },
    }
    if decimals is not None:
        d["decimals"] = decimals
    return {
        "id": nid(),
        "type": "timeseries",
        "title": title,
        "description": desc,
        "datasource": targets[0]["datasource"],
        "gridPos": {"x": x, "y": y, "w": w, "h": h},
        "targets": targets,
        "fieldConfig": {"defaults": d, "overrides": []},
        "options": {
            "legend": {"displayMode": "list", "placement": "bottom", "showLegend": True},
            "tooltip": {"mode": "multi", "sort": "desc"},
        },
    }


def table(title, q, x, y, w=12, h=8, desc="", overrides=None):
    return {
        "id": nid(),
        "type": "table",
        "title": title,
        "description": desc,
        "datasource": q["datasource"],
        "gridPos": {"x": x, "y": y, "w": w, "h": h},
        "targets": [q],
        "fieldConfig": {
            "defaults": {"custom": {"align": "auto", "cellOptions": {"type": "auto"}}},
            "overrides": overrides or [],
        },
        "options": {"showHeader": True, "cellHeight": "sm"},
    }


def bargauge(title, q, x, y, w=12, h=8, unit="m", desc="", steps=None):
    return {
        "id": nid(),
        "type": "bargauge",
        "title": title,
        "description": desc,
        "datasource": q["datasource"],
        "gridPos": {"x": x, "y": y, "w": w, "h": h},
        "targets": [q],
        "fieldConfig": {
            "defaults": {
                "unit": unit,
                "decimals": 1,
                "min": 0,
                "thresholds": {"mode": "absolute", "steps": steps},
                "color": {"mode": "thresholds"},
            },
            "overrides": [],
        },
        "options": {
            "orientation": "horizontal",
            "displayMode": "gradient",
            "showUnfilled": True,
            "reduceOptions": {"calcs": ["lastNotNull"], "fields": "", "values": True},
            "valueMode": "color",
            "namePlacement": "left",
        },
    }


def row(title, y):
    return {
        "id": nid(),
        "type": "row",
        "title": title,
        "collapsed": False,
        "gridPos": {"x": 0, "y": y, "w": 24, "h": 1},
        "panels": [],
    }


def dashboard(uid, title, panels, desc, time_from="now-30m"):
    return {
        "uid": uid,
        "title": title,
        "description": desc,
        "tags": ["mta", "streaming"],
        "timezone": "browser",
        "schemaVersion": 39,
        "version": 1,
        "editable": True,
        "graphTooltip": 1,
        "refresh": "10s",
        "time": {"from": time_from, "to": "now"},
        "panels": panels,
        "templating": {"list": []},
        "annotations": {"list": []},
        "links": [
            {
                "title": "Pipeline health" if uid == "mta-live" else "Subway live",
                "type": "link",
                "url": "/d/mta-pipeline" if uid == "mta-live" else "/d/mta-live",
                "icon": "dashboard",
            }
        ],
    }


GOOD = [{"color": "green", "value": None}]
SLIP = [
    {"color": "green", "value": None},
    {"color": "yellow", "value": 1},
    {"color": "orange", "value": 2},
    {"color": "red", "value": 4},
]

# ---------------------------------------------------------------- live
p = []
p.append(
    stat(
        "Trains in service",
        sql(
            """
select sum(active_trains) as trains from marts.route_activity_1m
where window_start = (select max(window_start) from marts.route_activity_1m) - interval '1 minute'
""",
            "table",
        ),
        0,
        0,
        desc="Distinct trips reporting a position in the last complete minute.",
    )
)
p.append(
    stat(
        "Median headway",
        sql(
            """
select percentile_cont(0.5) within group (order by headway_min) as headway
from marts.headways where $__timeFilter(arrived_at) and headway_min is not null
""",
            "table",
        ),
        4,
        0,
        unit="m",
        decimals=1,
        desc="Median minutes between consecutive trains of a route at the same platform.",
    )
)
p.append(
    stat(
        "Avg prediction slip",
        sql(
            """
select sum(avg_slip_min * upcoming_stops) / nullif(sum(upcoming_stops), 0) as slip from marts.route_delay_now
""",
            "table",
        ),
        8,
        0,
        unit="m",
        decimals=2,
        thresholds=SLIP,
        desc="How much later trains are now predicted to reach their upcoming stops than first predicted. "
        "A schedule-free delay proxy.",
    )
)
p.append(
    stat(
        "Bunched arrivals",
        sql(
            """
select count(*) as bunched from marts.headways
where $__timeFilter(arrived_at) and headway_min < 2
""",
            "table",
        ),
        12,
        0,
        thresholds=[{"color": "green", "value": None}, {"color": "orange", "value": 5}, {"color": "red", "value": 15}],
        desc="Arrivals less than 2 minutes behind the previous train on the same route and platform.",
    )
)
p.append(
    stat(
        "Active alerts",
        sql("select count(*) as alerts from marts.active_alerts", "table"),
        16,
        0,
        thresholds=[{"color": "green", "value": None}, {"color": "orange", "value": 1}],
    )
)
p.append(
    stat(
        "Data freshness",
        sql(
            """
select extract(epoch from now() - max(last_seen_feed_ts)) as age from raw.stop_predictions
""",
            "table",
        ),
        20,
        0,
        unit="s",
        decimals=0,
        thresholds=[
            {"color": "green", "value": None},
            {"color": "orange", "value": 90},
            {"color": "red", "value": 300},
        ],
        desc="Seconds since the newest MTA snapshot that reached the warehouse.",
    )
)

p.append(
    ts(
        "Trains in service by route",
        [
            sql("""
select window_start as time, route_id as metric, active_trains as value
from marts.route_activity_1m
where $__timeFilter(window_start) and window_start < (select max(window_start) from marts.route_activity_1m)
order by 1
""")
        ],
        0,
        4,
        desc="Spark 1-minute tumbling windows on feed time, watermark 2 minutes, written in update mode.",
        stack=True,
    )
)
p.append(
    ts(
        "Headway by route (5-minute average)",
        [
            sql("""
select $__timeGroupAlias(arrived_at, '5m'), route_id as metric, avg(headway_min) as value
from marts.headways
where $__timeFilter(arrived_at) and headway_min is not null
group by 1, 2 order by 1
""")
        ],
        12,
        4,
        unit="m",
        decimals=1,
        fill=0,
    )
)
p.append(
    bargauge(
        "Prediction slip by route, now",
        sql(
            """
select route_id, avg_slip_min as "avg slip" from marts.route_delay_now order by avg_slip_min desc
""",
            "table",
        ),
        0,
        12,
        steps=SLIP,
        desc="Average of (latest − first) predicted arrival over each route's upcoming stops in the latest snapshot.",
    )
)
p.append(
    table(
        "Worst headway gaps (last 30 min)",
        sql(
            """
select route_id as route, stop_id as platform, arrived_at as "arrived", round(headway_min::numeric, 1) as "gap (min)"
from marts.headways
where arrived_at > now() - interval '30 minutes' and headway_min is not null
order by headway_min desc limit 10
""",
            "table",
        ),
        12,
        12,
    )
)
p.append(
    table(
        "Service alerts",
        sql(
            """
select array_to_string(route_ids, ' ') as routes, effect, header_text as alert, active_start as since
from marts.active_alerts order by active_start desc
""",
            "table",
        ),
        0,
        20,
        w=24,
        h=6,
        overrides=[
            {"matcher": {"id": "byName", "options": "alert"}, "properties": [{"id": "custom.width", "value": 900}]}
        ],
    )
)
live = dashboard(
    "mta-live", "MTA subway live", p, "Live NYC subway service from MTA GTFS-realtime: Redpanda → Spark → Postgres."
)

# ---------------------------------------------------------------- pipeline
_ids = itertools.count(1)
p = []
p.append(
    stat(
        "Rows written (window)",
        sql(
            """
select sum(rows_written) as rows from monitoring.batch_metrics where $__timeFilter(processed_at)
""",
            "table",
        ),
        0,
        0,
    )
)
p.append(
    stat(
        "Rows quarantined (window)",
        sql(
            """
select coalesce(sum(rows_quarantined), 0) as rows from monitoring.batch_metrics where $__timeFilter(processed_at)
""",
            "table",
        ),
        4,
        0,
        thresholds=[{"color": "green", "value": None}, {"color": "orange", "value": 1}],
    )
)
p.append(
    stat(
        "DQ pass rate",
        sql(
            """
select avg(case when success then 1.0 else 0.0 end) as pass from monitoring.dq_results where $__timeFilter(run_at)
""",
            "table",
        ),
        8,
        0,
        unit="percentunit",
        decimals=1,
        thresholds=[
            {"color": "red", "value": None},
            {"color": "orange", "value": 0.95},
            {"color": "green", "value": 0.99},
        ],
        desc="Share of expectation runs (expectation × micro-batch) that passed.",
    )
)
p.append(
    stat(
        "Avg feed lag",
        sql(
            """
select avg(avg_feed_lag_s) as lag from monitoring.batch_metrics where $__timeFilter(processed_at) and rows_in > 0
""",
            "table",
        ),
        12,
        0,
        unit="s",
        decimals=1,
        desc="Seconds between the MTA's snapshot timestamp and the producer reading it.",
    )
)
p.append(
    stat(
        "Events/s into Redpanda",
        prom("sum(rate(mta_messages_produced_total[2m]))", "events/s"),
        16,
        0,
        decimals=1,
        unit="short",
        desc="Producer-side rate over the last 2 minutes.",
    )
)
p.append(
    stat(
        "Feed errors (window)",
        prom('sum(increase(mta_feed_polls_total{status="error"}[$__range])) or vector(0)', "errors"),
        20,
        0,
        decimals=0,
        thresholds=[{"color": "green", "value": None}, {"color": "red", "value": 1}],
    )
)

p.append(
    ts(
        "Rows per minute by stream",
        [
            sql("""
select $__timeGroupAlias(processed_at, '1m'), stream as metric, sum(rows_written) as value
from monitoring.batch_metrics where $__timeFilter(processed_at)
group by 1, 2 order by 1
""")
        ],
        0,
        4,
        draw="bars",
        stack=True,
    )
)
p.append(
    ts(
        "Quarantined rows by stream",
        [
            sql("""
select $__timeGroupAlias(processed_at, '1m'), stream as metric, sum(rows_quarantined) as value
from monitoring.batch_metrics where $__timeFilter(processed_at)
group by 1, 2 order by 1
""")
        ],
        12,
        4,
        draw="bars",
        stack=True,
    )
)
p.append(
    ts(
        "Micro-batch duration",
        [
            sql("""
select processed_at as time, stream as metric, duration_ms as value
from monitoring.batch_metrics where $__timeFilter(processed_at) and rows_in > 0 order by 1
""")
        ],
        0,
        12,
        w=8,
        unit="ms",
    )
)
p.append(
    ts(
        "Events produced by topic",
        [prom("sum by (topic) (rate(mta_messages_produced_total[2m]))", "{{topic}}")],
        8,
        12,
        w=8,
        unit="short",
        desc="Producer-side Prometheus counter.",
    )
)
p.append(
    ts(
        "Feed age at poll",
        [prom("mta_feed_age_seconds", "{{feed}}")],
        16,
        12,
        w=8,
        unit="s",
        desc="How stale each MTA feed was when polled. MTA refreshes roughly every 30 s.",
    )
)
p.append(
    ts(
        "Redpanda log end offset growth",
        [
            prom(
                'sum by (redpanda_topic) (deriv(redpanda_kafka_max_offset{redpanda_topic=~"mta\\\\..*"}[2m]))',
                "{{redpanda_topic}}",
            )
        ],
        0,
        20,
        w=8,
        unit="short",
        desc="Broker-side records per second per topic.",
    )
)
p.append(
    table(
        "Expectations with failures",
        sql(
            """
select stream, expectation, column_name as "column", severity, failed_batches as "failed batches",
       unexpected_rows as "bad rows", checked_rows as "checked rows", last_failure as "last failure"
from monitoring.dq_summary where failed_batches > 0 order by last_failure desc
""",
            "table",
        ),
        8,
        20,
        w=16,
        overrides=[
            {
                "matcher": {"id": "byName", "options": "severity"},
                "properties": [
                    {"id": "custom.cellOptions", "value": {"type": "color-text"}},
                    {
                        "id": "mappings",
                        "value": [
                            {
                                "type": "value",
                                "options": {
                                    "error": {"color": "red", "index": 0},
                                    "warn": {"color": "orange", "index": 1},
                                },
                            }
                        ],
                    },
                ],
            }
        ],
    )
)
p.append(
    table(
        "Latest quarantined records",
        sql(
            """
select quarantined_at as "when", stream, array_to_string(failed_checks, ', ') as "failed checks", record::text as record
from quarantine.records order by id desc limit 50
""",
            "table",
        ),
        0,
        28,
        w=24,
        h=8,
    )
)
pipe = dashboard(
    "mta-pipeline",
    "MTA pipeline health",
    p,
    "Throughput, freshness and Great Expectations results for the streaming pipeline.",
)

out = sys.argv[1]
for name, d in (("mta_live.json", live), ("mta_pipeline.json", pipe)):
    with open(f"{out}/{name}", "w") as f:
        f.write(json.dumps(d, indent=2) + "\n")
print("ok")
