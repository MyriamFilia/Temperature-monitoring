"""Kafka readings -> one-minute average per sensor -> MongoDB."""
import json
import os
from datetime import datetime, timezone

from pymongo import MongoClient, ReplaceOne
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    avg,
    coalesce,
    col,
    count,
    expr,
    from_json,
    lit,
    round as round_,
    when,
    window,
)
from pyspark.sql.streaming import StreamingQueryListener

ALERT_THRESHOLD_C = 30
SCHEMA = "sensor_id STRING, event_time TIMESTAMP, temperature_c DOUBLE"


def create_session():
    spark = (
        SparkSession.builder.appName("temperature-averages")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", 2)
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    return spark


def compute_averages(messages):
    """Turn Kafka rows (value, timestamp) into one row per sensor and minute."""
    valid = (
        col("sensor_id").isNotNull()
        & col("temperature_c").between(-20, 80)
        # Late: the watermark alone is not enough. Replaying Kafka in one batch
        # would count readings that were dropped live, so compare with the time
        # Kafka stored, which never changes.
        # Future: one such reading would push the watermark forward and make
        # Spark drop every valid reading after it.
        & col("event_time").between(
            col("sent_at") - expr("INTERVAL 2 MINUTES"),
            col("sent_at") + expr("INTERVAL 1 MINUTE"),
        )
    )
    readings = (
        messages.select(
            from_json(col("value").cast("string"), SCHEMA).alias("m"),
            col("timestamp").alias("sent_at"),
        )
        .select("m.*", "sent_at")
        .withColumn("valid", coalesce(valid, lit(False)))
        .observe("readings", count(when(~col("valid"), 1)).alias("ignored"))
        .filter("valid")
        .withWatermark("event_time", "2 minutes")
        .dropDuplicates(["sensor_id", "event_time"])
    )
    return (
        readings.groupBy(window("event_time", "1 minute"), "sensor_id")
        .agg(
            # Rounded because the last digits depend on the order of the sum.
            round_(avg("temperature_c"), 6).alias("avg_temperature_c"),
            count("*").alias("reading_count"),
        )
        .select(
            "sensor_id",
            col("window.start").alias("window_start"),
            "avg_temperature_c",
            "reading_count",
            (col("avg_temperature_c") > ALERT_THRESHOLD_C).alias("alert"),
        )
    )


def to_document(row):
    return {
        "_id": f"{row.sensor_id}|{row.window_start:%Y-%m-%dT%H:%M:%SZ}",
        **row.asDict(),
        "updated_at": datetime.now(timezone.utc),
    }


def mongo_writer(collection):
    def write(batch, _batch_id):
        # shortcut: collect() is fine for a few sensors, use the MongoDB Spark
        # connector if one batch ever holds thousands of averages
        documents = [to_document(row) for row in batch.collect()]
        if documents:
            # Same _id = same document, so replaying a batch changes nothing.
            collection.bulk_write(
                [ReplaceOne({"_id": d["_id"]}, d, upsert=True) for d in documents]
            )

    return write


class ProgressLog(StreamingQueryListener):
    """One JSON line per batch, used to measure latency and ignored readings."""

    def onQueryStarted(self, event):
        pass

    def onQueryProgress(self, event):
        p = event.progress
        observed = p.observedMetrics.get("readings")
        print(
            json.dumps(
                {
                    "batch": p.batchId,
                    "started_at": p.timestamp,
                    "duration_ms": p.durationMs.get("triggerExecution"),
                    "input_rows": p.numInputRows,
                    "ignored": observed.ignored if observed else 0,
                    "dropped_by_watermark": sum(
                        s.numRowsDroppedByWatermark for s in p.stateOperators
                    ),
                    "event_time": dict(p.eventTime),
                }
            ),
            flush=True,
        )

    def onQueryIdle(self, event):
        pass

    def onQueryTerminated(self, event):
        pass


def main():
    spark = create_session()
    spark.streams.addListener(ProgressLog())
    collection = MongoClient(os.environ["MONGO_URI"]).monitoring.window_averages
    messages = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", os.environ["KAFKA_BOOTSTRAP"])
        .option("subscribe", "temperature-readings")
        .option("startingOffsets", "earliest")
        .load()
    )
    (
        compute_averages(messages)
        .writeStream.outputMode("update")
        .foreachBatch(mongo_writer(collection))
        .option("checkpointLocation", "/checkpoints/averages")
        .trigger(processingTime="10 seconds")
        .start()
        .awaitTermination()
    )


if __name__ == "__main__":
    main()
