import argparse
import csv
import json
import os
import sys
import threading
import time
from collections import Counter
from datetime import datetime
from pathlib import Path
from statistics import mean
from uuid import uuid4

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "tache2" / "projet4_tache2"))


def select_events(data, count, attack_ratio):
    from producer import read_rows, label_of

    targets = {"ATTACK": round(count * attack_ratio)}
    targets["BENIGN"] = count - targets["ATTACK"]
    selected = {"BENIGN": [], "ATTACK": []}
    for event_id, row in read_rows(str(data)):
        label = label_of(row)
        if label is None:
            raise ValueError("Le jeu de test doit contenir Label.")
        group = "BENIGN" if label.upper() == "BENIGN" else "ATTACK"
        if len(selected[group]) < targets[group]:
            selected[group].append((event_id, row))
        if all(len(selected[k]) == targets[k] for k in targets):
            break
    if any(len(selected[k]) != targets[k] for k in targets):
        raise ValueError(f"Donnees insuffisantes : { {k: len(v) for k, v in selected.items()} }")
    import random
    events = selected["BENIGN"] + selected["ATTACK"]
    random.Random(42).shuffle(events)
    return events


def create_topics(bootstrap, topics):
    from kafka.admin import KafkaAdminClient, NewTopic

    admin = KafkaAdminClient(bootstrap_servers=bootstrap, request_timeout_ms=30000)
    try:
        admin.create_topics([NewTopic(name, num_partitions=n, replication_factor=1)
                             for name, n in topics.items()])
    finally:
        admin.close()


def publish(bootstrap, topic, events, rate):
    from kafka import KafkaProducer
    from producer import to_event

    producer = KafkaProducer(bootstrap_servers=bootstrap, acks="all",
                             retries=5, linger_ms=20)
    futures = []
    start = time.monotonic()
    try:
        for i, (eid, row) in enumerate(events):
            delay = start + i / rate - time.monotonic()
            if delay > 0:
                time.sleep(delay)
            payload = json.dumps(to_event(eid, row, True), default=str).encode()
            futures.append(producer.send(topic, key=eid.encode(), value=payload))
        producer.flush(timeout=60)
        counts = Counter(f.get(timeout=30).partition for f in futures)
        return counts, time.monotonic() - start
    finally:
        producer.close()


def read_metrics(path):
    if not path.exists():
        return []
    with path.open(newline="", encoding="utf-8") as handle:
        return list(csv.DictReader(handle))


def summarize(rows, partition_counts, batch_partitions, elapsed, trigger, partitions, count):
    total = sum(int(r["rows"]) for r in rows)
    valid = sum(int(r["valid"]) for r in rows)
    invalid = sum(int(r["invalid"]) for r in rows)
    processing = sum(float(r["processing_s"]) for r in rows)
    if total != count or sum(partition_counts.values()) != count or valid + invalid != count:
        raise RuntimeError(f"Comptage incomplet : {total}/{count}, valides={valid}, invalides={invalid}")
    return {
        "trigger_s": trigger,
        "kafka_input_partitions": partitions,
        "kafka_partitions_nonempty": len(partition_counts),
        "spark_max_input_batch_partitions": max(batch_partitions, default=0),
        "spark_cores": 4,
        "events": total,
        "valid": valid,
        "invalid": invalid,
        "suspects": sum(int(r["suspects"]) for r in rows),
        "nonempty_batches": len(rows),
        "processing_mean_s": round(mean(float(r["processing_s"]) for r in rows), 3),
        "processing_max_s": round(max(float(r["processing_s"]) for r in rows), 3),
        "batches_processing_over_trigger": sum(float(r["processing_s"]) > trigger for r in rows),
        "processing_throughput_rows_s": round(total / processing, 3),
        "e2e_throughput_rows_s": round(total / elapsed, 3),
        "latency_weighted_mean_s": round(sum(int(r["valid"]) * float(r["latency_mean_s"])
                                            for r in rows) / valid, 3) if valid else "",
        "latency_max_s": round(max(float(r["latency_max_s"]) for r in rows), 3) if valid else "",
        "elapsed_s": round(elapsed, 3),
    }


def run_case(spark, detector, a, events, out, tag, trigger, partitions):
    from pyspark.sql import functions as F
    from streaming_detection import batch_processor

    case = out / f"t{trigger}-p{partitions}"
    case.mkdir()
    prefix = f"ids-bench-{tag}-t{trigger}-p{partitions}"
    input_topic = prefix + "-in"
    output_topic = prefix + "-out"
    invalid_topic = prefix + "-invalid"
    create_topics(a.bootstrap, {input_topic: partitions, output_topic: 3, invalid_topic: 3})
    metrics = case / "batches.csv"
    args = argparse.Namespace(bootstrap=a.bootstrap, output_topic=output_topic,
                              invalid_topic=invalid_topic, trigger=f"{trigger} seconds",
                              metrics=str(metrics))
    handler = batch_processor(detector, args)
    completed = threading.Event()
    batch_partitions = []
    processed = 0
    completed_at = None

    def process(batch, batch_id):
        nonlocal processed, completed_at
        n = batch._jdf.rdd().getNumPartitions()
        handler(batch, batch_id)
        rows = read_metrics(metrics)
        if rows and int(rows[-1]["batch_id"]) == batch_id:
            batch_partitions.append(n)
            with (case / "spark_partitions.csv").open("a", newline="") as handle:
                writer = csv.writer(handle)
                if handle.tell() == 0:
                    writer.writerow(["batch_id", "spark_input_partitions"])
                writer.writerow([batch_id, n])
            processed += int(rows[-1]["rows"])
            if processed >= len(events):
                completed_at = time.monotonic()
                completed.set()

    stream = (spark.readStream.format("kafka")
              .option("kafka.bootstrap.servers", a.bootstrap)
              .option("subscribe", input_topic)
              .option("startingOffsets", "earliest")
              .option("maxOffsetsPerTrigger", 10000)
              .load()
              .select(F.col("value").cast("string").alias("value")))
    query = (stream.writeStream.foreachBatch(process)
             .trigger(processingTime=f"{trigger} seconds")
             .option("checkpointLocation", (case / "checkpoint").resolve().as_uri())
             .start())
    try:
        deadline = time.monotonic() + 120
        while query.lastProgress is None:
            if not query.isActive:
                raise RuntimeError(str(query.exception()))
            if time.monotonic() > deadline:
                raise TimeoutError("Le consommateur Kafka ne demarre pas.")
            time.sleep(0.5)
        print(f"\n=== TRIGGER {trigger}s | PARTITIONS {partitions} | {len(events)} evenements ===", flush=True)
        begin = time.monotonic()
        counts, publish_s = publish(a.bootstrap, input_topic, events, a.rate)
        deadline = time.monotonic() + a.timeout
        while not completed.wait(1):
            if not query.isActive:
                raise RuntimeError(str(query.exception()))
            if time.monotonic() > deadline:
                raise TimeoutError(f"Seulement {processed}/{len(events)} evenements traites.")
        elapsed = completed_at - begin
        rows = read_metrics(metrics)
        with (case / "kafka_partitions.csv").open("w", newline="") as handle:
            writer = csv.writer(handle)
            writer.writerow(["partition", "events"])
            writer.writerows((i, counts.get(i, 0)) for i in range(partitions))
        result = summarize(rows, counts, batch_partitions, elapsed, trigger, partitions, len(events))
        result["publication_s"] = round(publish_s, 3)
        result["target_rate"] = a.rate
        return result
    finally:
        if query.isActive:
            query.stop()


def main():
    p = argparse.ArgumentParser(description="Comparaison des triggers 1/5/10 s et partitions Kafka 1/3/6.")
    p.add_argument("--data", default="data/test.parquet")
    p.add_argument("--model", default="models/rf_pipeline")
    p.add_argument("--bootstrap", default="localhost:9092")
    p.add_argument("--events", type=int, default=600)
    p.add_argument("--rate", type=float, default=10)
    p.add_argument("--attack-ratio", type=float, default=0.3)
    p.add_argument("--timeout", type=int, default=300)
    a = p.parse_args()
    if a.events < 10 or a.rate <= 0 or not 0 <= a.attack_ratio <= 1:
        p.error("Parametres invalides")
    if not Path(a.data).exists() or not Path(a.model).exists():
        p.error("Jeu de test ou modele introuvable. Lancer depuis projet4-intrusions.")
    tag = datetime.now().strftime("%Y%m%d-%H%M%S") + "-" + uuid4().hex[:6]
    out = Path("tache3") / "benchmarks" / tag
    out.mkdir(parents=True)
    print("Selection d'un echantillon fixe du jeu de test...", flush=True)
    events = select_events(a.data, a.events, a.attack_ratio)
    with (out / "sample_ids.csv").open("w", newline="") as handle:
        writer = csv.writer(handle)
        writer.writerow(["event_id"])
        writer.writerows((eid,) for eid, _ in events)
    import pyspark
    from pyspark.ml.util import JavaMLReader
    from pyspark.ml import PipelineModel
    from pyspark.sql import SparkSession
    from streaming_detection import Detector

    PipelineModel.load = classmethod(lambda cls, path: JavaMLReader(cls).load(path))
    spark = (SparkSession.builder.appName("IDS - Comparaison streaming")
             .master("local[4]")
             .config("spark.sql.shuffle.partitions", "3")
             .config("spark.sql.ansi.enabled", "false")
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.mapKeyDedupPolicy", "LAST_WIN")
             .config("spark.jars.packages", f"org.apache.spark:spark-sql-kafka-0-10_2.12:{pyspark.__version__}")
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    try:
        detector = Detector([a.model], "is_attack", ["BENIGN", "ATTACK"])
        print(f"Modele charge : {len(detector.inputs)} features", flush=True)
        # Warm-up is deliberately excluded from the final CSV.
        print("Echauffement Spark (60 evenements, non inclus dans les resultats).", flush=True)
        warm = out / "warmup"
        warm.mkdir()
        run_case(spark, detector, a, events[:60], warm, tag + "-warm", 5, 3)
        summary = out / "summary.csv"
        configurations = [(5, 3), (1, 3), (10, 3), (5, 1), (5, 6)]
        for trigger, partitions in configurations:
            result = run_case(spark, detector, a, events, out, tag, trigger, partitions)
            with summary.open("a", newline="", encoding="utf-8") as handle:
                writer = csv.DictWriter(handle, fieldnames=list(result))
                if handle.tell() == 0:
                    writer.writeheader()
                writer.writerow(result)
            print(json.dumps(result, ensure_ascii=False), flush=True)
        print(f"\nRESULTATS : {summary.resolve()}", flush=True)
        print(summary.read_text(), flush=True)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
