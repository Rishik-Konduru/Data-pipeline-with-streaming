import pandas as pd

from mta_stream import quality


def _pred(**over):
    row = dict(trip_uid="20261102:1_A..N", route_id="A", stop_id="A27N", direction="N", feed="gtfs-ace",
               feed_ts=1000, ingest_ts=1002.0, feed_lag_s=2.0, arrival_ts=1300, arrival_offset_s=300)
    row.update(over)
    return row


def test_clean_batch_passes():
    v = quality.validate("stop_predictions", pd.DataFrame([_pred(), _pred(stop_id="A28N")]))
    assert v.success
    assert len(v.valid) == 2 and v.invalid.empty
    assert all(c.success for c in v.checks)


def test_error_rows_are_quarantined_with_reasons():
    df = pd.DataFrame([
        _pred(),
        _pred(route_id=""),                                   # no route
        _pred(stop_id="R1", direction="1"),                   # malformed stop id (+ warn on direction)
        _pred(arrival_ts=0, arrival_offset_s=-1000 - 1_793_624_400),  # 1970
    ])
    v = quality.validate("stop_predictions", df)
    assert not v.success
    assert len(v.valid) == 1
    assert v.invalid.loc[v.invalid["route_id"] == "", "failed_checks"].iloc[0] == ["be_in_set:route_id"]
    assert v.invalid.loc[v.invalid["stop_id"] == "R1", "failed_checks"].iloc[0] == ["match_regex:stop_id"]
    assert v.invalid.loc[v.invalid["arrival_ts"] == 0, "failed_checks"].iloc[0] == ["be_between:arrival_offset_s"]


def test_warnings_are_recorded_but_rows_still_load():
    v = quality.validate("stop_predictions", pd.DataFrame([_pred(feed_lag_s=900.0)]))
    assert v.success and len(v.valid) == 1
    lag = next(c for c in v.checks if c.column == "feed_lag_s")
    assert lag.severity == "warn" and not lag.success and lag.unexpected_count == 1


def test_nulls_are_caught():
    v = quality.validate("stop_predictions", pd.DataFrame([_pred(route_id=None), _pred(arrival_ts=None, arrival_offset_s=None)]))
    assert v.valid.empty
    assert sorted(sum(v.invalid["failed_checks"], [])) == ["not_be_null:arrival_ts", "not_be_null:route_id"]


def test_arrival_from_the_future_is_quarantined():
    row = dict(trip_uid="t", route_id="L", stop_id="L01N", direction="N", feed="gtfs-l", feed_ts=1000,
               ingest_ts=1002.0, feed_lag_s=2.0, event_ts=1000 + 6 * 3600, event_offset_s=6 * 3600)
    v = quality.validate("train_arrivals", pd.DataFrame([row]))
    assert v.invalid["failed_checks"].iloc[0] == ["be_between:event_offset_s"]


def test_empty_batch():
    v = quality.validate("service_alerts", pd.DataFrame())
    assert v.success and v.valid.empty and v.checks == []
