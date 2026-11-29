"""Great Expectations checks run on every streaming micro-batch.

Each stream has an expectation suite. Every expectation carries a severity in its meta:

* error: rows that fail are quarantined (quarantine.records) and not loaded
* warn:  the result is recorded in monitoring.dq_results, but rows still load

The checks run on the micro-batch as a pandas DataFrame. Batches are small (seconds of
feed data), and pandas lets GX return the index of every failing row, which drives the
row-level quarantine.
"""

from __future__ import annotations

import logging
import os
import threading
from dataclasses import dataclass
from functools import cache

import pandas as pd

os.environ.setdefault("GX_ANALYTICS_ENABLED", "False")

import great_expectations as gx  # noqa: E402
import great_expectations.expectations as gxe  # noqa: E402

from . import config  # noqa: E402

logging.getLogger("great_expectations").setLevel(logging.WARNING)

STOP_ID = r"^[A-Z0-9]{3}[NS]$"
ROUTES = sorted(config.KNOWN_ROUTES)
ERROR, WARN = {"severity": "error"}, {"severity": "warn"}
# Spark runs each streaming query's foreachBatch on its own thread; GX contexts aren't thread-safe.
_LOCK = threading.Lock()


def _suites() -> dict[str, list]:
    # A GX expectation object belongs to one suite, so shared checks are built per suite.
    def common():
        return [
            gxe.ExpectColumnValuesToNotBeNull(column="trip_uid", meta=ERROR),
            # Column-map expectations skip nulls, so nulls get their own checks.
            gxe.ExpectColumnValuesToNotBeNull(column="route_id", meta=ERROR),
            gxe.ExpectColumnValuesToNotBeNull(column="stop_id", meta=ERROR),
            gxe.ExpectColumnValuesToBeInSet(column="route_id", value_set=ROUTES, meta=ERROR),
            gxe.ExpectColumnValuesToMatchRegex(column="stop_id", regex=STOP_ID, meta=ERROR),
            gxe.ExpectColumnValuesToBeInSet(column="direction", value_set=["N", "S"], meta=WARN),
            # Seconds between the MTA publishing the snapshot and us reading it.
            gxe.ExpectColumnValuesToBeBetween(column="feed_lag_s", min_value=-5, max_value=300, meta=WARN),
        ]

    return {
        "stop_predictions": common()
        + [
            # A predicted arrival should be within an hour behind / four hours ahead of the snapshot.
            gxe.ExpectColumnValuesToBeBetween(column="arrival_offset_s", min_value=-3600, max_value=4 * 3600, meta=ERROR),
            gxe.ExpectColumnValuesToNotBeNull(column="arrival_ts", meta=ERROR),
        ],
        "train_arrivals": common()
        + [
            # A train can't have arrived after the snapshot that reports it (allowing a little clock skew).
            gxe.ExpectColumnValuesToBeBetween(column="event_offset_s", min_value=-6 * 3600, max_value=60, meta=ERROR),
        ],
        "service_alerts": [
            gxe.ExpectColumnValuesToNotBeNull(column="alert_id", meta=ERROR),
            gxe.ExpectColumnValuesToNotBeNull(column="header_text", meta=WARN),
            gxe.ExpectColumnValuesToBeBetween(column="feed_lag_s", min_value=-5, max_value=300, meta=WARN),
        ],
    }


@cache
def _context():
    ctx = gx.get_context(mode="ephemeral")
    ctx.variables.progress_bars = {"globally": False}
    ds = ctx.data_sources.add_pandas("microbatches")
    batch_defs, suites = {}, {}
    for stream, expectations in _suites().items():
        asset = ds.add_dataframe_asset(stream)
        batch_defs[stream] = asset.add_batch_definition_whole_dataframe(stream)
        suite = ctx.suites.add(gx.ExpectationSuite(name=stream))
        for e in expectations:
            suite.add_expectation(e)
        suites[stream] = suite
    return ctx, batch_defs, suites


@dataclass
class CheckResult:
    expectation: str
    column: str
    severity: str
    success: bool
    element_count: int
    unexpected_count: int


@dataclass
class Validation:
    valid: pd.DataFrame
    invalid: pd.DataFrame  # failing rows plus a failed_checks column (list of names)
    checks: list[CheckResult]

    @property
    def success(self) -> bool:
        return all(c.success for c in self.checks if c.severity == "error")


def _name(cfg) -> str:
    return cfg.type.removeprefix("expect_column_values_to_")


def validate(stream: str, df: pd.DataFrame) -> Validation:
    """Run the stream's suite on df and split it into loadable and quarantined rows."""
    if df.empty:
        return Validation(df, df.assign(failed_checks=pd.Series(dtype=object)), [])
    df = df.reset_index(drop=True)
    with _LOCK:
        _, batch_defs, suites = _context()
        result = batch_defs[stream].get_batch(batch_parameters={"dataframe": df}).validate(
            suites[stream], result_format="COMPLETE"
        )
    failed: dict[int, list[str]] = {}
    checks = []
    for r in result.results:
        cfg = r.expectation_config
        severity = (cfg.meta or {}).get("severity", "error")
        column = cfg.kwargs.get("column", "")
        if r.exception_info and r.exception_info.get("raised_exception"):
            raise RuntimeError(f"{stream}: {cfg.type} on {column} raised: {r.exception_info['exception_message']}")
        name = _name(cfg)
        checks.append(
            CheckResult(name, column, severity, bool(r.success), int(r.result.get("element_count", len(df))),
                        int(r.result.get("unexpected_count") or 0))
        )
        if severity == "error":
            for i in r.result.get("unexpected_index_list") or []:
                failed.setdefault(int(i), []).append(f"{name}:{column}")
    bad = df.index.isin(list(failed))
    invalid = df[bad].copy()
    invalid["failed_checks"] = [failed[i] for i in invalid.index]
    return Validation(df[~bad], invalid, checks)
