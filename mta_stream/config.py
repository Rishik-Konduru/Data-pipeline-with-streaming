"""Runtime settings, all overridable through environment variables."""

from __future__ import annotations

import os

MTA_BASE = "https://api-endpoint.mta.info/Dataservice/mtagtfsfeeds/"

# Subway GTFS-realtime feeds (keyless since 2024). Name -> URL path.
SUBWAY_FEEDS: dict[str, str] = {
    "gtfs-ace": "nyct%2Fgtfs-ace",
    "gtfs-bdfm": "nyct%2Fgtfs-bdfm",
    "gtfs-g": "nyct%2Fgtfs-g",
    "gtfs-jz": "nyct%2Fgtfs-jz",
    "gtfs-nqrw": "nyct%2Fgtfs-nqrw",
    "gtfs-l": "nyct%2Fgtfs-l",
    "gtfs": "nyct%2Fgtfs",  # 1 2 3 4 5 6 7 and 42 St shuttle
    "gtfs-si": "nyct%2Fgtfs-si",
}
ALERTS_FEED = ("subway-alerts", "camsys%2Fsubway-alerts")

# Every route id the subway feeds publish. Anything else is quarantined.
KNOWN_ROUTES = frozenset(
    "1 2 3 4 5 5X 6 6X 7 7X A B C D E F FX G J L M N Q R W Z GS FS H SI".split()
)


def env(name: str, default: str) -> str:
    return os.environ.get(name, default)


# A different prefix gives an isolated set of topics (the integration tests use one).
TOPIC_PREFIX = env("TOPIC_PREFIX", "mta")
TOPIC_TRIP_UPDATES = f"{TOPIC_PREFIX}.trip_updates"
TOPIC_VEHICLE_POSITIONS = f"{TOPIC_PREFIX}.vehicle_positions"
TOPIC_ALERTS = f"{TOPIC_PREFIX}.alerts"
ALL_TOPICS = (TOPIC_TRIP_UPDATES, TOPIC_VEHICLE_POSITIONS, TOPIC_ALERTS)

KAFKA_BOOTSTRAP = env("KAFKA_BOOTSTRAP", "localhost:19092")
DATABASE_URL = env("DATABASE_URL", "postgresql://mta:mta@localhost:5433/mta")
POLL_SECONDS = float(env("POLL_SECONDS", "30"))
CHECKPOINT_DIR = env("CHECKPOINT_DIR", "/tmp/mta-checkpoints")
SPARK_KAFKA_PACKAGE = env("SPARK_KAFKA_PACKAGE", "org.apache.spark:spark-sql-kafka-0-10_2.13:4.0.1")
