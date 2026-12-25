"""Modele JOUET sur donnees synthetiques, pour developper avant de recevoir le vrai modele.
Ne jamais presenter ses resultats dans le rapport."""
import argparse, csv, os, random

from pyspark.ml import Pipeline
from pyspark.ml.classification import RandomForestClassifier
from pyspark.ml.feature import StringIndexer, VectorAssembler
from pyspark.sql import SparkSession

HEADER = ["Flow ID", " Source IP", " Destination IP", " Protocol", " Timestamp",
          " Flow Duration", " Total Fwd Packets", " SYN Flag Count", " Label"]


def synthetic_rows(n, seed=7):
    r = random.Random(seed)
    for i in range(n):
        attack = r.random() < 0.3
        yield [f"demo-{i}", f"192.168.1.{r.randint(2, 30)}", "192.168.1.200", 6,
               "7/7/2017 10:30", r.randint(1, 500) if attack else r.randint(400, 90000),
               r.randint(80, 400) if attack else r.randint(1, 100),
               int(attack and r.random() < 0.8), "DDoS" if attack else "BENIGN"]


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--out", default="demo")
    a = p.parse_args()
    os.makedirs(a.out, exist_ok=True)
    rows = list(synthetic_rows(2000))
    with open(f"{a.out}/flows.csv", "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(HEADER)
        w.writerows(rows)
    spark = SparkSession.builder.appName("demo-model").getOrCreate()
    df = spark.createDataFrame(rows, [h.strip() for h in HEADER])
    features = ["Flow Duration", "Total Fwd Packets", "SYN Flag Count"]
    model = Pipeline(stages=[
        StringIndexer(inputCol="Label", outputCol="labelIndex"),
        VectorAssembler(inputCols=features, outputCol="features"),
        RandomForestClassifier(labelCol="labelIndex", numTrees=10, seed=1),
    ]).fit(df)
    model.write().overwrite().save(f"{a.out}/model")
    spark.stop()


if __name__ == "__main__":
    main()
