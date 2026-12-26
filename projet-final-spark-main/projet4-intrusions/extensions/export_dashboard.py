import argparse
from pathlib import Path

from pyspark.sql import SparkSession, functions as F


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--hdfs-root", default="hdfs://localhost:8020/ids")
    p.add_argument("--output", default="extensions/results/dashboard.parquet")
    p.add_argument("--max-rows", type=int, default=100000)
    a = p.parse_args()
    if a.max_rows < 1:
        p.error("--max-rows doit etre positif")
    output = Path(a.output)
    output.parent.mkdir(parents=True, exist_ok=True)
    spark = (SparkSession.builder.appName("IDS - Export supervision")
             .master("local[2]").config("spark.sql.session.timeZone", "UTC")
             .config("spark.hadoop.dfs.client.use.datanode.hostname", "true").getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    try:
        frame = spark.read.parquet(a.hdfs_root.rstrip("/") + "/predictions")
        cols = ["alert_id", "event_id", "published_at", "processed_at", "src_ip", "dst_ip",
                "protocol", "predicted_class", "is_suspect", "confidence", "validation_error"]
        snapshot = frame.select(*cols).orderBy(F.desc_nulls_last("published_at")).limit(a.max_rows).toPandas()
        temporary = output.with_suffix(".tmp.parquet")
        snapshot.to_parquet(temporary, index=False)
        temporary.replace(output)
        print(f"Export reel depuis HDFS : {len(snapshot)} predictions -> {output}")
        if len(snapshot) == a.max_rows:
            print("Limite atteinte : le tableau de bord couvre seulement les predictions les plus recentes.")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
