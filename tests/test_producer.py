import time

from mta_stream import producer


def _laps(fixtures_dir, monkeypatch, **kw):
    monkeypatch.setattr(producer.time, "sleep", lambda s: None)
    return list(producer.replay_snapshots(fixtures_dir, stop=lambda: False, **kw))


def test_replay_without_rebase_keeps_recorded_times(fixtures_dir, monkeypatch):
    snaps = _laps(fixtures_dir, monkeypatch, speed=0, rebase=False, loop=False)
    assert len(snaps) == 30 * 5
    assert min(s.feed_ts for s in snaps) == 1793624400


def test_rebased_replay_never_lands_in_the_future(fixtures_dir, monkeypatch):
    for speed in (0, 1, 5):
        snaps = _laps(fixtures_dir, monkeypatch, speed=speed, rebase=True, loop=False)
        first, last = min(s.feed_ts for s in snaps), max(s.feed_ts for s in snaps)
        now = time.time()
        assert last - first == 29 * 30
        # sleep is patched out, so every snapshot is "emitted" now: the first must not be ahead,
        # and with an instant backfill neither may the last.
        assert first <= now
        if speed == 0:
            assert last <= now
        # Timestamps are aligned to whole minutes, so they can sit up to a minute behind.
        if speed == 0:
            assert now - last < 65
        if speed == 1:
            assert now - first < 65  # (sleep is patched out, so "later" never comes)


def test_shift_moves_timestamps_but_not_zeros(fixtures_dir):
    from mta_stream import feeds

    s = feeds.parse("gtfs", (fixtures_dir / "018" / "gtfs.pb").read_bytes())
    zeros = sum(1 for e in s.message.entity if e.HasField("trip_update")
                for u in e.trip_update.stop_time_update if u.arrival.time == 0)
    assert zeros == 1  # the injected 1970 arrival
    before = s.message.header.timestamp
    producer._shift(s.message, 1000, lap=2)
    assert s.message.header.timestamp == before + 1000
    tu = next(e.trip_update for e in s.message.entity if e.HasField("trip_update"))
    assert tu.trip.start_date == "20261104"
    assert sum(1 for e in s.message.entity if e.HasField("trip_update")
               for u in e.trip_update.stop_time_update if u.arrival.time == 0) == 1


def test_publish_produces_one_message_per_event(fixtures_dir):
    from mta_stream import feeds

    class FakeProducer:
        def __init__(self):
            self.sent = []

        def produce(self, topic, key, value, on_delivery):
            self.sent.append((topic, key))

        def poll(self, _):
            return 0

    s = feeds.parse("gtfs-l", (fixtures_dir / "005" / "gtfs-l.pb").read_bytes())
    fp = FakeProducer()
    n = producer.publish(fp, s, ingest_ts=s.feed_ts + 2)
    assert n == len(fp.sent) == len(list(feeds.events(s)))
