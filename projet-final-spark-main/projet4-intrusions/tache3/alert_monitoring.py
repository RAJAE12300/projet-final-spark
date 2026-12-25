import argparse
import csv
import time
from pathlib import Path

from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import (
    BooleanType, DoubleType, StringType, StructField, StructType
)

SCHEMA = StructType([
    StructField(name, StringType()) for name in (
        "event_id", "event_time", "published_at", "src_ip", "dst_ip",
        "protocol", "predicted_class", "processed_at"
    )
] + [
    StructField("is_suspect", BooleanType()),
    StructField("confidence", DoubleType())
])


def session(args):
    import pyspark
    return (SparkSession.builder.appName("IDS - Alertes et supervision")
            .master(args.master)
            .config("spark.jars.packages",
                    f"org.apache.spark:spark-sql-kafka-0-10_2.12:{pyspark.__version__}")
            .config("spark.sql.session.timeZone", "UTC")
            .config("spark.sql.ansi.enabled", "false")
            .config("spark.sql.shuffle.partitions", str(args.partitions))
            .config("spark.hadoop.dfs.client.use.datanode.hostname", "true")
            .getOrCreate())


def read_predictions(spark, args):
    raw = (spark.readStream.format("kafka")
           .option("kafka.bootstrap.servers", args.bootstrap)
           .option("subscribe", args.input_topic)
           .option("startingOffsets", args.starting_offsets)
           .option("maxOffsetsPerTrigger", args.max_offsets)
           .load()
           .select(F.col("value").cast("string").alias("raw_json"),
                   F.col("partition").alias("kafka_partition"),
                   F.col("offset").alias("kafka_offset"),
                   F.col("timestamp").alias("kafka_timestamp")))
    parsed = (raw.withColumn("data", F.from_json("raw_json", SCHEMA))
              .select("raw_json", "kafka_partition", "kafka_offset",
                      "kafka_timestamp", "data.*")
              .withColumn("published_ts", F.to_timestamp("published_at"))
              .withColumn("predicted_class", F.upper(F.trim("predicted_class"))))
    error = (F.when(F.col("event_id").isNull() | (F.trim("event_id") == ""),
                    "event_id_manquant")
             .when(F.col("published_ts").isNull(), "published_at_invalide")
             .when(F.col("predicted_class").isNull() | (F.col("predicted_class") == ""),
                   "classe_manquante")
             .when(F.col("is_suspect").isNull(), "indicateur_manquant")
             .when(F.col("is_suspect") != (F.col("predicted_class") != "BENIGN"),
                   "classe_incoherente"))
    return (parsed.withColumn("validation_error", error)
            .withColumn("confidence",
                        F.when(F.col("confidence").between(0.0, 1.0), F.col("confidence")))
            .withColumn("alert_id", F.sha2(F.to_json(F.struct(
                "event_id", "published_at")), 256))
            .withColumn("storage_date", F.to_date(F.coalesce(
                "published_ts", "kafka_timestamp"))))


def alerts_from(valid):
    return valid.filter("is_suspect").select(
        "alert_id", "event_id", "event_time", "published_at", "published_ts",
        "src_ip", "dst_ip", "protocol", "predicted_class", "is_suspect",
        "confidence", "processed_at", "storage_date"
    )


def window_counts(valid, watermark):
    return (valid.withWatermark("published_ts", watermark)
            .groupBy(F.window("published_ts", "10 seconds"))
            .agg(F.count("*").alias("total"),
                 F.sum(F.col("is_suspect").cast("long")).alias("suspects"))
            .withColumn("normaux", F.col("total") - F.col("suspects"))
            .select(F.col("window.start").alias("window_start"),
                    F.col("window.end").alias("window_end"),
                    "total", "normaux", "suspects")
            .withColumn("storage_date", F.to_date("window_start")))


def parquet_sink(df, name, args):
    return (df.writeStream.queryName(name).format("parquet")
            .outputMode("append").partitionBy("storage_date")
            .option("path", f"{args.hdfs_root}/{name}")
            .option("checkpointLocation", f"{args.checkpoint_root}/{name}")
            .trigger(processingTime=args.trigger).start())


def kafka_sink(alerts, args):
    payload = alerts.drop("storage_date", "published_ts")
    return (payload.select(F.col("alert_id").alias("key"),
                           F.to_json(F.struct(*payload.columns),
                                     {"ignoreNullFields": "false"}).alias("value"))
            .writeStream.queryName("alertes_kafka").format("kafka")
            .option("kafka.bootstrap.servers", args.bootstrap)
            .option("topic", args.alert_topic)
            .option("checkpointLocation", f"{args.checkpoint_root}/alertes_kafka")
            .outputMode("append").trigger(processingTime=args.trigger).start())


def report_progress(queries, seen, writer):
    for query in queries:
        for progress in query.recentProgress:
            batch = progress["batchId"]
            key = (query.name, batch)
            if key in seen or progress["numInputRows"] == 0:
                continue
            seen.add(key)
            row = [query.name, batch, progress["timestamp"], progress["numInputRows"],
                   round(progress["inputRowsPerSecond"], 2),
                   round(progress["processedRowsPerSecond"], 2),
                   progress["durationMs"].get("triggerExecution", 0)]
            writer.writerow(row)
            print(f"{query.name} | batch={batch} | lignes={row[3]} | "
                  f"debit={row[5]} lignes/s | duree={row[6]} ms", flush=True)


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--bootstrap", default="localhost:9092")
    p.add_argument("--input-topic", default="network-predictions")
    p.add_argument("--alert-topic", default="intrusion-alerts")
    p.add_argument("--hdfs-root", default="hdfs://localhost:8020/ids")
    p.add_argument("--checkpoint-root")
    p.add_argument("--starting-offsets", choices=["earliest", "latest"], default="earliest")
    p.add_argument("--trigger", default="5 seconds")
    p.add_argument("--watermark", default="20 seconds")
    p.add_argument("--max-offsets", type=int, default=10000)
    p.add_argument("--partitions", type=int, default=3)
    p.add_argument("--master", default="local[4]")
    p.add_argument("--duration", type=int, default=0)
    p.add_argument("--metrics", default="tache3/metrics.csv")
    args = p.parse_args()
    if args.partitions < 1 or args.max_offsets < 1 or args.duration < 0:
        p.error("Valeurs numeriques invalides")
    args.hdfs_root = args.hdfs_root.rstrip("/")
    args.checkpoint_root = (args.checkpoint_root or
                            f"{args.hdfs_root}/checkpoints").rstrip("/")
    if not args.hdfs_root.startswith("hdfs://") or not args.checkpoint_root.startswith("hdfs://"):
        p.error("Le stockage et les checkpoints doivent etre sur HDFS")

    spark = session(args)
    spark.sparkContext.setLogLevel("WARN")
    queries = []
    try:
        predictions = read_predictions(spark, args)
        valid = predictions.filter("validation_error is null")
        alerts = alerts_from(valid)
        queries.append(parquet_sink(predictions, "predictions", args))
        queries.append(parquet_sink(alerts, "alertes", args))
        queries.append(kafka_sink(alerts, args))
        queries.append(parquet_sink(window_counts(valid, args.watermark), "fenetres", args))
        print("Jobs 5 et 6 actifs : Kafka, HDFS et fenetres de 10 s", flush=True)
        path = Path(args.metrics)
        path.parent.mkdir(parents=True, exist_ok=True)
        new = not path.exists() or path.stat().st_size == 0
        with path.open("a", newline="", encoding="utf-8") as handle:
            writer = csv.writer(handle)
            if new:
                writer.writerow(["query", "batch_id", "timestamp", "input_rows",
                                 "input_rows_s", "processed_rows_s", "trigger_ms"])
            seen = set()
            start = time.monotonic()
            while not args.duration or time.monotonic() - start < args.duration:
                if spark.streams.awaitAnyTermination(3):
                    for query in queries:
                        if query.exception():
                            raise query.exception()
                    break
                report_progress(queries, seen, writer)
                handle.flush()
            report_progress(queries, seen, writer)
    except KeyboardInterrupt:
        pass
    finally:
        for query in queries:
            if query.isActive:
                query.stop()
        spark.stop()


if __name__ == "__main__":
    main()
