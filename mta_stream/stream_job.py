"""Spark Structured Streaming: Redpanda topics -> data quality -> Postgres.

Four streaming queries, each with its own checkpoint:

    mta.trip_updates      -> explode stop predictions  -> raw.stop_predictions   (upsert latest)
    mta.vehicle_positions -> dedupe STOPPED_AT reports -> raw.train_arrivals     (insert once)
    mta.vehicle_positions -> 1-minute windows by route -> marts.route_activity_1m (update mode)
    mta.alerts            ->                              raw.service_alerts     (upsert)

Every micro-batch goes through quality.validate() before it is written (see sink.py for
how replays stay idempotent).

    python -m mta_stream.stream_job                  # run continuously
    python -m mta_stream.stream_job --available-now  # drain what's in the topics, then exit
"""

from __future__ import annotations

import argparse
import json
import logging
import time
from collections.abc import Callable
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T

from . import config, quality, sink

log = logging.getLogger("mta.stream")

_BASE = [
    T.StructField("feed", T.StringType()),
    T.StructField("feed_ts", T.LongType()),
    T.StructField("ingest_ts", T.DoubleType()),
]
TRIP_UPDATE = T.StructType(
    _BASE
    + [
        T.StructField("trip_uid", T.StringType()),
        T.StructField("trip_id", T.StringType()),
        T.StructField("start_date", T.StringType()),
        T.StructField("route_id", T.StringType()),
        T.StructField("direction", T.StringType()),
        T.StructField(
            "stop_time_updates",
            T.ArrayType(
                T.StructType(
                    [
                        T.StructField("stop_id", T.StringType()),
                        T.StructField("arrival_ts", T.LongType()),
                        T.StructField("departure_ts", T.LongType()),
                    ]
                )
            ),
        ),
    ]
)
VEHICLE_POSITION = T.StructType(
    _BASE
    + [
        T.StructField("trip_uid", T.StringType()),
        T.StructField("trip_id", T.StringType()),
        T.StructField("start_date", T.StringType()),
        T.StructField("route_id", T.StringType()),
        T.StructField("stop_id", T.StringType()),
        T.StructField("direction", T.StringType()),
        T.StructField("current_status", T.StringType()),
        T.StructField("current_stop_sequence", T.IntegerType()),
        T.StructField("event_ts", T.LongType()),
    ]
)
ALERT = T.StructType(
    _BASE
    + [
        T.StructField("alert_id", T.StringType()),
        T.StructField("route_ids", T.ArrayType(T.StringType())),
        T.StructField("effect", T.StringType()),
        T.StructField("header_text", T.StringType()),
        T.StructField("active_start", T.LongType()),
        T.StructField("active_end", T.LongType()),
    ]
)


# ---------------------------------------------------------------- transformations
# Pure DataFrame -> DataFrame, so they run the same on a stream or in a unit test.


def parse(kafka_df: DataFrame, schema: T.StructType) -> DataFrame:
    return (
        kafka_df.select(F.from_json(F.col("value").cast("string"), schema).alias("e"))
        .select("e.*")
        .withColumn("feed_time", F.timestamp_seconds("feed_ts"))
        .withColumn("feed_lag_s", F.col("ingest_ts") - F.col("feed_ts"))
    )


def stop_predictions(trip_updates: DataFrame) -> DataFrame:
    """One row per trip x upcoming stop."""
    return (
        trip_updates.select("*", F.explode("stop_time_updates").alias("stu"))
        .select(
            "feed", "feed_ts", "ingest_ts", "feed_lag_s", "trip_uid", "route_id",
            F.col("stu.stop_id").alias("stop_id"),
            F.substring(F.col("stu.stop_id"), -1, 1).alias("direction"),
            F.coalesce("stu.arrival_ts", "stu.departure_ts").alias("arrival_ts"),
        )
        .withColumn("arrival_offset_s", F.col("arrival_ts") - F.col("feed_ts"))
    )


def arrival_reports(positions: DataFrame) -> DataFrame:
    """Vehicle positions where a train is stopped at a platform."""
    return (
        positions.where(F.col("current_status") == "STOPPED_AT")
        .select("feed", "feed_ts", "feed_time", "ingest_ts", "feed_lag_s", "trip_uid", "route_id",
                "stop_id", "direction", "event_ts")
        .withColumn("event_offset_s", F.col("event_ts") - F.col("feed_ts"))
    )


def route_activity(positions: DataFrame, watermark: str = "2 minutes") -> DataFrame:
    return (
        positions.where(F.col("route_id").isin(sorted(config.KNOWN_ROUTES)))
        .withWatermark("feed_time", watermark)
        .groupBy(F.window("feed_time", "1 minute").alias("w"), "route_id")
        .agg(
            # Exact distinct counts aren't supported on streams; HLL++ is exact at these sizes.
            F.approx_count_distinct("trip_uid").alias("active_trains"),
            F.count("*").alias("position_updates"),
            F.sum(F.when(F.col("current_status") == "STOPPED_AT", 1).otherwise(0)).alias("stopped_reports"),
            F.avg("feed_lag_s").alias("avg_feed_lag_s"),
            F.max("feed_lag_s").alias("max_feed_lag_s"),
        )
        .select(F.col("w.start").alias("window_start"), "*")
        .drop("w")
    )


# ---------------------------------------------------------------- micro-batch writers


def _query_id(checkpoint: Path) -> str:
    # Written by Spark when the query first starts; constant for the life of the checkpoint.
    return json.loads((checkpoint / "metadata").read_text())["id"]


def batch_writer(stream: str, checkpoint: Path, write: Callable, validate: bool = True) -> Callable:
    def run(batch_df: DataFrame, batch_id: int) -> None:
        started = time.monotonic()
        pdf = batch_df.toPandas()
        qid = _query_id(checkpoint)
        with sink.connect() as conn, conn.cursor() as cur:
            if sink.already_committed(cur, stream, qid, batch_id):
                log.info("%s batch %d already committed, skipping replay", stream, batch_id)
                return
            if validate:
                v = quality.validate(stream, pdf)
                valid, invalid, checks = v.valid, v.invalid, v.checks
            else:
                valid, invalid, checks = pdf, pdf.iloc[0:0], []
            written = write(cur, valid)
            quarantined = sink.write_quarantine(cur, stream, qid, batch_id, invalid)
            sink.write_checks(cur, stream, qid, batch_id, checks)
            has_feed = not pdf.empty and "feed_ts" in pdf
            sink.write_batch_metrics(
                cur, stream, qid, batch_id, rows_in=len(pdf), rows_written=written, rows_quarantined=quarantined,
                max_feed_ts=pdf["feed_ts"].max() if has_feed else None,
                avg_feed_lag_s=pdf["feed_lag_s"].mean() if has_feed else None,
                duration_ms=int((time.monotonic() - started) * 1000),
            )
        log.info("%s batch %d: %d in, %d written, %d quarantined", stream, batch_id, len(pdf), written, quarantined)

    return run


# ---------------------------------------------------------------- wiring


def spark_session(master: str = "local[*]") -> SparkSession:
    return (
        SparkSession.builder.appName("mta-streaming")
        .master(master)
        .config("spark.jars.packages", config.SPARK_KAFKA_PACKAGE)
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.sql.execution.arrow.pyspark.enabled", "true")
        .config("spark.sql.streaming.stateStore.providerClass",
                "org.apache.spark.sql.execution.streaming.state.RocksDBStateStoreProvider")
        .config("spark.ui.showConsoleProgress", "false")
        .getOrCreate()
    )


def read_topic(spark: SparkSession, topic: str, bootstrap: str) -> DataFrame:
    return (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", bootstrap)
        .option("subscribe", topic)
        .option("startingOffsets", "earliest")
        .option("maxOffsetsPerTrigger", 50_000)
        .option("failOnDataLoss", "false")  # topics have 3-day retention
        .load()
    )


def start(spark: SparkSession, bootstrap: str, checkpoint_root: Path, available_now: bool, interval: str):
    trips = parse(read_topic(spark, config.TOPIC_TRIP_UPDATES, bootstrap), TRIP_UPDATE)
    positions = parse(read_topic(spark, config.TOPIC_VEHICLE_POSITIONS, bootstrap), VEHICLE_POSITION)
    alerts = parse(read_topic(spark, config.TOPIC_ALERTS, bootstrap), ALERT)

    # Arrivals are deduplicated in Spark state as well as by the table's primary key: a train
    # dwelling 40 s is reported in two 30 s polls. The watermark is on feed time, not the
    # train's own timestamp, so one record with a bad clock can't push the watermark hours
    # ahead and get every later record dropped as late.
    arrivals = (
        arrival_reports(positions)
        .withWatermark("feed_time", "10 minutes")
        .dropDuplicatesWithinWatermark(["trip_uid", "stop_id"])
        .drop("feed_time")
    )

    plan = [
        ("stop_predictions", stop_predictions(trips), "append", sink.upsert_stop_predictions, True),
        ("train_arrivals", arrivals, "append", sink.insert_arrivals, True),
        ("route_activity", route_activity(positions), "update", sink.upsert_route_activity, False),
        ("service_alerts", alerts, "append", sink.upsert_alerts, True),
    ]
    queries = []
    for name, df, mode, write, validate in plan:
        cp = checkpoint_root / name
        w = (
            df.writeStream.queryName(name)
            .outputMode(mode)
            .option("checkpointLocation", str(cp))
            .foreachBatch(batch_writer(name, cp, write, validate))
        )
        w = w.trigger(availableNow=True) if available_now else w.trigger(processingTime=interval)
        queries.append(w.start())
    return queries


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--bootstrap", default=config.KAFKA_BOOTSTRAP)
    ap.add_argument("--checkpoints", type=Path, default=Path(config.CHECKPOINT_DIR))
    ap.add_argument("--available-now", action="store_true", help="process everything available, then stop")
    ap.add_argument("--trigger", default="15 seconds", help="micro-batch interval in continuous mode")
    ap.add_argument("--master", default="local[*]")
    args = ap.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    for noisy in ("py4j", "great_expectations"):
        logging.getLogger(noisy).setLevel(logging.WARNING)

    sink.init_schema()
    spark = spark_session(args.master)
    spark.sparkContext.setLogLevel("WARN")
    queries = start(spark, args.bootstrap, args.checkpoints, args.available_now, args.trigger)
    for q in queries:
        q.awaitTermination()  # re-raises the query's exception if it failed
    log.info("all queries finished")


if __name__ == "__main__":
    main()
