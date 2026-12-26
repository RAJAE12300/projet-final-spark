import argparse
import csv
import json
import sys
from datetime import datetime
from pathlib import Path
from uuid import uuid4

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "tache3"))
import benchmark_streaming as bench
sys.path.insert(0, str(ROOT / "tache2" / "projet4_tache2"))


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--data", default="data/test.parquet")
    p.add_argument("--model", default="models/rf_pipeline")
    p.add_argument("--bootstrap", default="localhost:9092")
    p.add_argument("--events", type=int, default=600)
    p.add_argument("--rates", type=float, nargs="+", default=[10, 25, 50])
    p.add_argument("--attack-ratio", type=float, default=.3)
    p.add_argument("--timeout", type=int, default=300)
    a = p.parse_args()
    if not Path(a.data).exists() or not Path(a.model).exists():
        p.error("Donnees ou modele introuvables.")
    if a.events < 10 or any(rate <= 0 for rate in a.rates):
        p.error("Valeurs invalides.")
    events = bench.select_events(a.data, a.events, a.attack_ratio)
    tag = datetime.now().strftime("%Y%m%d-%H%M%S") + "-" + uuid4().hex[:6]
    out = Path("extensions/results") / ("rates-" + tag)
    out.mkdir(parents=True)
    import pyspark
    from pyspark.ml import PipelineModel
    from pyspark.ml.util import JavaMLReader
    from pyspark.sql import SparkSession
    from streaming_detection import Detector
    PipelineModel.load = classmethod(lambda cls, path: JavaMLReader(cls).load(path))
    spark = (SparkSession.builder.appName("IDS - Debits de publication").master("local[4]")
             .config("spark.sql.shuffle.partitions", "3").config("spark.sql.ansi.enabled", "false")
             .config("spark.sql.session.timeZone", "UTC").config("spark.sql.mapKeyDedupPolicy", "LAST_WIN")
             .config("spark.jars.packages", f"org.apache.spark:spark-sql-kafka-0-10_2.12:{pyspark.__version__}")
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    try:
        detector = Detector([a.model], "is_attack", ["BENIGN", "ATTACK"])
        a.rate = a.rates[0]
        warm = out / "warmup"
        warm.mkdir()
        bench.run_case(spark, detector, a, events[:60], warm, tag+"-warm", 5, 3)
        summary = out / "summary.csv"
        for i, rate in enumerate(a.rates):
            a.rate = rate
            folder = out / f"rate-{i}-{rate:g}"
            folder.mkdir()
            result = bench.run_case(spark, detector, a, events, folder, f"{tag}-r{i}", 5, 3)
            with summary.open("a", newline="", encoding="utf-8") as handle:
                writer = csv.DictWriter(handle, fieldnames=list(result))
                if handle.tell() == 0:
                    writer.writeheader()
                writer.writerow(result)
            print(json.dumps(result), flush=True)
        print("RESULTATS :", summary.resolve(), flush=True)
        print(summary.read_text(), flush=True)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
