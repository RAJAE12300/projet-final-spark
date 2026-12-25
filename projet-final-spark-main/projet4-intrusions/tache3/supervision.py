import argparse
import time
from datetime import datetime, timezone

from pyspark.sql import SparkSession, functions as F
from pyspark.errors import AnalysisException


def overview(df, limit):
    valid = df.filter("validation_error is null").persist()
    try:
        stats = valid.agg(F.count("*").alias("total"),
                          F.sum(F.col("is_suspect").cast("long")).alias("suspects"),
                          F.countDistinct("alert_id").alias("publications_uniques")).first()
        total = stats["total"]
        suspects = stats["suspects"] or 0
        print(f"Total analyse : {total} | Normal : {total - suspects} | Suspect : {suspects}")
        print(f"Part suspecte : {100 * suspects / total if total else 0:.2f} %")
        print(f"Publications uniques : {stats['publications_uniques']} | "
              f"Doublons potentiels : {total - stats['publications_uniques']}")
        print(f"Predictions invalides : {df.filter('validation_error is not null').count()}")

        print("\nEvolution du trafic par fenetre de 10 secondes (UTC)")
        windows = (valid.groupBy(F.window("published_ts", "10 seconds"))
                   .agg(F.count("*").alias("total"),
                        F.sum(F.col("is_suspect").cast("long")).alias("suspects"))
                   .withColumn("normaux", F.col("total") - F.col("suspects"))
                   .select(F.col("window.start").alias("debut"),
                           F.col("window.end").alias("fin"),
                           "total", "normaux", "suspects")
                   .orderBy(F.desc("debut")).limit(limit).orderBy("debut"))
        windows.show(limit, truncate=False)

        print("\nDistribution des classes predites")
        valid.groupBy("predicted_class").count().orderBy(F.desc("count")).show(limit, False)

        print("\nDistribution des intrusions par categorie")
        (valid.filter("is_suspect").groupBy("predicted_class").count()
         .withColumn("pourcentage", F.round(F.col("count") * 100.0 / max(suspects, 1), 2))
         .orderBy(F.desc("count")).show(limit, False))

        print("\nPrincipales sources des alertes")
        (valid.filter("is_suspect")
         .withColumn("source", F.when(F.trim("src_ip") != "", F.col("src_ip"))
                     .otherwise(F.lit("INCONNUE")))
         .groupBy("source").count().orderBy(F.desc("count"), "source").show(limit, False))
    finally:
        valid.unpersist()


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--hdfs-root", default="hdfs://localhost:8020/ids")
    p.add_argument("--watch", type=int, default=0)
    p.add_argument("--limit", type=int, default=20)
    p.add_argument("--master", default="local[2]")
    args = p.parse_args()
    if args.watch < 0 or args.limit < 1:
        p.error("Valeurs numeriques invalides")
    spark = (SparkSession.builder.appName("IDS - Tableau de supervision")
             .master(args.master)
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.shuffle.partitions", "3")
             .config("spark.hadoop.dfs.client.use.datanode.hostname", "true")
             .getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    path = args.hdfs_root.rstrip("/") + "/predictions"
    try:
        while True:
            print("\n=== Supervision IDS |", datetime.now(timezone.utc).isoformat(), "===")
            try:
                df = spark.read.parquet(path)
            except AnalysisException as exc:
                if exc.getErrorClass() not in ("PATH_NOT_FOUND", "UNABLE_TO_INFER_SCHEMA"):
                    raise
                print("En attente des premieres predictions HDFS...")
            else:
                overview(df, args.limit)
            if not args.watch:
                break
            time.sleep(args.watch)
    except KeyboardInterrupt:
        pass
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
