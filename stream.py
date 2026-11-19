"""Decode Kafka events with Spark Structured Streaming and checkpoint the offsets."""

import argparse
import json
from pathlib import Path

from pyspark.sql import SparkSession, functions as f


SCHEMA = (
    "event_id STRING, station STRING, station_time STRING, moisture_pct DOUBLE, "
    "temp_c DOUBLE, rh_pct DOUBLE, rain_mm DOUBLE"
)


def ingest(topic, root):
    spark = SparkSession.builder.appName("SCAN moisture observations").config("spark.sql.session.timeZone", "UTC").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    kafka = (spark.readStream.format("kafka").option("kafka.bootstrap.servers", "kafka:9092")
             .option("subscribe", topic).option("startingOffsets", "earliest").option("failOnDataLoss", "true").load())
    event = kafka.select(
        f.col("key").cast("string").alias("delivery_key"),
        f.from_json(f.col("value").cast("string"), SCHEMA).alias("event"),
        f.col("timestamp").alias("broker_time"), "partition", "offset",
    ).select("event.*", "delivery_key", "broker_time", "partition", "offset")
    valid = (
        (f.col("event_id") == f.col("delivery_key")) & f.col("event_id").rlike("^[0-9a-f]{64}$")
        & f.col("station").isin("2049", "2036") & f.col("station_time").rlike(r"^2024-05-\d\dT\d\d:\d\d:\d\d$")
        & f.col("moisture_pct").between(0, 100) & f.col("rh_pct").between(0, 100)
        & f.col("rain_mm").between(0, 500) & f.col("temp_c").between(-70, 70)
    )
    event = event.withColumn("valid", f.coalesce(valid, f.lit(False))).withColumn("spark_time", f.current_timestamp())
    query = (event.writeStream.format("parquet").outputMode("append").option("path", str(root / "events"))
             .option("checkpointLocation", str(root / "checkpoint")).trigger(availableNow=True).start())
    query.awaitTermination()
    records = [{"offset_rows": obj["numInputRows"], "elapsed_ms": obj.get("durationMs", {}).get("triggerExecution")}
               for obj in query.recentProgress]
    spark.stop()
    return records


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("topic")
    parser.add_argument("output", type=Path)
    parser.add_argument("phase")
    args = parser.parse_args()
    report = ingest(args.topic, args.output)
    (args.output / f"{args.phase}-spark.json").write_text(json.dumps(report, indent=2), encoding="utf-8")
