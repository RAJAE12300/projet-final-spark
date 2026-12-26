import argparse
import csv
import json
import time
from datetime import datetime, timezone
from pathlib import Path
from uuid import uuid4

EXCLUDED = {"Flow ID", "Source IP", "Destination IP", "Timestamp", "Source Port", "Label", "is_attack"}


def metrics(confusion, labels):
    total = sum(confusion.values())
    results = []
    for label in labels:
        tp = confusion.get((label, label), 0)
        support = sum(n for (truth, _), n in confusion.items() if truth == label)
        predicted = sum(n for (_, pred), n in confusion.items() if pred == label)
        precision = tp / predicted if predicted else 0.0
        recall = tp / support if support else 0.0
        f1 = 2 * precision * recall / (precision + recall) if precision + recall else 0.0
        results.append(dict(label=label, support=support, precision=precision, recall=recall, f1=f1))
    observed = [r for r in results if r["support"]]
    summary = dict(accuracy=sum(confusion.get((x, x), 0) for x in labels) / total if total else 0,
                   macro_f1=sum(r["f1"] for r in observed) / len(observed) if observed else 0,
                   weighted_f1=sum(r["f1"] * r["support"] for r in results) / total if total else 0,
                   evaluated_rows=total)
    if labels == [0, 1]:
        summary.update(precision=results[1]["precision"], recall=results[1]["recall"],
                       f1=results[1]["f1"],
                       false_positive_rate=confusion.get((0, 1), 0) / results[0]["support"]
                       if results[0]["support"] else 0)
    return summary, results


def write_csv(path, rows):
    if not rows:
        return
    with path.open("w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=list(dict.fromkeys(k for row in rows for k in row)))
        writer.writeheader()
        writer.writerows(rows)


def features_for(df):
    return [c for c in df.columns if c not in EXCLUDED]


def prepare(df, features):
    from pyspark.sql import functions as F

    missing = [c for c in ["Label", *features] if c not in df.columns]
    if missing:
        raise ValueError(f"Colonnes manquantes : {missing}")
    label = F.regexp_replace(F.trim(F.col("Label").cast("string")), r"^Web Attack\s+\S+\s+", "Web Attack - ")
    data = df.select(label.alias("Label"), *[F.col(f"`{c}`").cast("double").alias(c) for c in features])
    bad = F.col("Label").isNull() | (F.col("Label") == "")
    for c in features:
        v = F.col(f"`{c}`")
        bad = bad | v.isNull() | F.isnan(v) | (F.abs(v) == float("inf"))
    return (data.filter(~bad).withColumn("is_attack",
            F.when(F.upper("Label") == "BENIGN", 0.0).otherwise(1.0)))


def stratify(df, key, quotas, seed=42):
    counts = {r[key]: r["count"] for r in df.groupBy(key).count().collect()}
    fractions = {k: min(1.0, n / counts[k]) for k, n in quotas.items() if counts.get(k, 0)}
    return df.sampleBy(key, fractions, seed)


def stages(features, classifier=None):
    from pyspark.ml.feature import VectorAssembler, StandardScaler
    result = [VectorAssembler(inputCols=features, outputCol="features_raw", handleInvalid="error"),
              StandardScaler(inputCol="features_raw", outputCol="features", withMean=False, withStd=True)]
    if classifier is not None:
        result.append(classifier)
    return result


def model_for(name, target):
    from pyspark.ml.classification import LogisticRegression, DecisionTreeClassifier, RandomForestClassifier
    if name == "LR":
        return LogisticRegression(labelCol=target, featuresCol="features", maxIter=20)
    if name == "DT":
        return DecisionTreeClassifier(labelCol=target, featuresCol="features", maxDepth=8, seed=42)
    return RandomForestClassifier(labelCol=target, featuresCol="features", numTrees=20, maxDepth=8, seed=42)


def evaluate(pred, target, labels):
    confusion = {(int(r[target]), int(r["prediction"])): int(r["count"])
                 for r in pred.groupBy(target, "prediction").count().collect()}
    summary, by_class = metrics(confusion, labels)
    return summary, by_class, confusion


def binary_sample(df, n, attack_ratio):
    attacks = round(n * attack_ratio)
    return stratify(df, "is_attack", {0.0: n - attacks, 1.0: attacks})


def train_binary(train, test, features, name):
    from pyspark.ml import Pipeline
    t = time.perf_counter()
    model = Pipeline(stages=stages(features, model_for(name, "is_attack"))).fit(train)
    train_s = time.perf_counter() - t
    score, _, confusion = evaluate(model.transform(test), "is_attack", [0, 1])
    return model, dict(**score, training_s=train_s,
                       tn=confusion.get((0, 0), 0), fp=confusion.get((0, 1), 0),
                       fn=confusion.get((1, 0), 0), tp=confusion.get((1, 1), 0))


def multiclass(train, test, features, out, cap):
    from pyspark.ml import Pipeline
    from pyspark.ml.feature import StringIndexerModel
    from pyspark.sql import functions as F

    labels = sorted(r["Label"] for r in train.select("Label").distinct().collect())
    # Keep every training class, including rare families. Test-only classes remain explicit.
    train_m = stratify(train, "Label", {x: cap for x in labels}).persist()
    observed = sorted(r["Label"] for r in train_m.select("Label").distinct().collect())
    if observed != labels:
        # Ensure rare classes omitted by approximate sampling retain their original rows.
        train_m.unpersist()
        missing = set(labels) - set(observed)
        train_m = (train_m.unionByName(train.filter(F.col("Label").isin(list(missing))))).persist()
    test_labels = sorted(r["Label"] for r in test.select("Label").distinct().collect())
    test_m = stratify(test, "Label", {x: max(100, cap // 4) for x in labels}).persist()
    indexer = StringIndexerModel.from_labels(labels, inputCol="Label", outputCol="family_index",
                                             handleInvalid="error")
    try:
        n_train, n_test = train_m.count(), test_m.count()
        t = time.perf_counter()
        pipeline = Pipeline(stages=[indexer, *stages(features, model_for("RF", "family_index"))])
        model = pipeline.fit(train_m)
        elapsed = time.perf_counter() - t
        result, per_class, confusion = evaluate(model.transform(test_m), "family_index", list(range(len(labels))))
        for row in per_class:
            row["label"] = labels[row["label"]]
        write_csv(out / "multiclass_by_family.csv", per_class)
        write_csv(out / "multiclass_confusion.csv",
                  [{"truth": labels[i], "prediction": labels[j], "count": n}
                   for (i, j), n in sorted(confusion.items())])
        model.write().save((out / "multiclass_model").resolve().as_uri())
        score = dict(**result, train_rows=n_train, test_rows=n_test, training_s=elapsed,
                     train_families=labels, test_only_families=sorted(set(test_labels) - set(labels)))
        (out / "multiclass_summary.json").write_text(json.dumps(score, indent=2), encoding="utf-8")
        print("MULTICLASSE", json.dumps(score), flush=True)
    finally:
        train_m.unpersist()
        test_m.unpersist()


def compare(train, test, features, out, base):
    from pyspark.sql import functions as F

    configs = [(base // 2, .35), (base, .35), (base * 2, .35), (base, .20), (base, .50)]
    rows = []
    for n, ratio in configs:
        sample = binary_sample(train, n, ratio).persist()
        try:
            info = sample.agg(F.count("*").alias("n"), F.sum("is_attack").alias("attacks")).first()
            if not info["n"] or not 0 < info["attacks"] < info["n"]:
                raise ValueError("Echantillon sans deux classes.")
            for name in ["LR", "DT", "RF"]:
                _, score = train_binary(sample, test, features, name)
                row = dict(model=name, requested_rows=n, requested_attack_ratio=ratio,
                           actual_train_rows=info["n"], actual_attack_fraction=info["attacks"] / info["n"],
                           **score)
                rows.append(row)
                write_csv(out / "model_comparison.csv", rows)
                print("COMPARAISON", json.dumps(row), flush=True)
        finally:
            sample.unpersist()


def anomaly(train, test, features, out, n):
    from pyspark.ml import Pipeline
    from pyspark.ml.clustering import KMeans
    from pyspark.ml.functions import vector_to_array
    from pyspark.sql import functions as F

    # Mixed data, class labels used only for later evaluation; no labels in KMeans fitting.
    fraction = min(1.0, n / max(train.count(), 1))
    sample = train.sample(False, fraction, seed=42).persist()
    try:
        model = Pipeline(stages=[*stages(features), KMeans(k=4, seed=42, featuresCol="features")]).fit(sample)
        centers = model.stages[-1].clusterCenters()
        matrix = F.array(*[F.array(*[F.lit(float(v)) for v in c]) for c in centers])

        def score(df):
            result = model.transform(df)
            center = F.element_at(matrix, F.col("prediction").cast("int") + 1)
            diffs = F.zip_with(vector_to_array("features"), center, lambda x, y: (x-y)*(x-y))
            return result.withColumn("distance", F.sqrt(F.aggregate(diffs, F.lit(0.0), lambda x,y: x+y)))
        cut = score(sample).approxQuantile("distance", [.95], .001)[0]
        pred = score(test).withColumn("prediction", (F.col("distance") > cut).cast("double"))
        result, _, conf = evaluate(pred, "is_attack", [0, 1])
        doc = dict(method="KMeans", k=4, threshold_training_p95=cut, **result,
                   tn=conf.get((0,0),0), fp=conf.get((0,1),0), fn=conf.get((1,0),0), tp=conf.get((1,1),0))
        (out / "anomaly_summary.json").write_text(json.dumps(doc, indent=2), encoding="utf-8")
        model.write().save((out / "anomaly_model").resolve().as_uri())
        print("ANOMALIES", json.dumps(doc), flush=True)
    finally:
        sample.unpersist()


def retrain(train, test, features, out, baseline_path):
    from pyspark.ml import PipelineModel
    from pyspark.ml.util import JavaMLReader
    candidate, score = train_binary(train, test, features, "RF")
    candidate.write().save((out / "candidate_rf").resolve().as_uri())
    baseline_score = None
    if baseline_path.exists():
        baseline = JavaMLReader(PipelineModel).load(str(baseline_path))
        baseline_score, _, _ = evaluate(baseline.transform(test), "is_attack", [0, 1])
    eligible = bool(baseline_score and score["f1"] >= baseline_score["f1"] and
                    score["false_positive_rate"] <= baseline_score["false_positive_rate"])
    doc = dict(timestamp=datetime.now(timezone.utc).isoformat(), candidate=score,
               baseline=baseline_score, gate_passed=eligible, active_model_unchanged=True,
               decision="candidate eligible for manual review" if eligible else "do not promote automatically")
    (out / "retraining_manifest.json").write_text(json.dumps(doc, indent=2), encoding="utf-8")
    print("REENTRAINEMENT", json.dumps(doc), flush=True)


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--train", default="cleaned/train.parquet")
    p.add_argument("--test", default="data/test.parquet")
    p.add_argument("--mode", choices=["all", "multiclass", "compare", "anomaly", "retrain"], default="all")
    p.add_argument("--base", type=int, default=10000)
    p.add_argument("--per-family", type=int, default=3000)
    p.add_argument("--test-size", type=int, default=20000)
    p.add_argument("--baseline", default="models/rf_pipeline")
    p.add_argument("--validated-new-data", action="store_true")
    a = p.parse_args()
    if not Path(a.train).exists() or not Path(a.test).exists():
        p.error("Fichiers train et test distincts requis. Ne pas entrainer sur le test d'origine.")
    if Path(a.train).resolve() == Path(a.test).resolve():
        p.error("Train et test doivent etre distincts.")
    if a.mode == "retrain" and not a.validated_new_data:
        p.error("Confirmer que les nouvelles donnees ont ete validees avec --validated-new-data.")
    if min(a.base, a.per_family, a.test_size) < 100:
        p.error("Tailles insuffisantes.")
    from pyspark.sql import SparkSession
    out = Path("extensions") / "results" / (datetime.now().strftime("%Y%m%d-%H%M%S") + "-" + uuid4().hex[:6])
    out.mkdir(parents=True)
    spark = (SparkSession.builder.appName("IDS - Extensions hors ligne").master("local[2]")
             .config("spark.sql.shuffle.partitions", "8").config("spark.sql.ansi.enabled", "false")
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    try:
        train_raw, test_raw = spark.read.parquet(str(Path(a.train).resolve())), spark.read.parquet(str(Path(a.test).resolve()))
        features = features_for(train_raw)
        if len(features) != 78:
            raise ValueError(f"78 caracteristiques attendues, trouve {len(features)} : {features}")
        train, test = prepare(train_raw, features), prepare(test_raw, features)
        if a.mode == "retrain":
            # New held-out validated data only; full validation (not sampled).
            retrain(train, test, features, out, Path(a.baseline))
        else:
            if a.mode in ("all", "multiclass"):
                multiclass(train, test, features, out, a.per_family)
            if a.mode in ("all", "compare", "anomaly"):
                fraction = min(1.0, a.test_size / max(test.count(), 1))
                fixed_test = test.sample(False, fraction, seed=73).persist()
                try:
                    print(f"TEST FIXE : {fixed_test.count()} lignes", flush=True)
                    if a.mode in ("all", "compare"):
                        compare(train, fixed_test, features, out, a.base)
                    if a.mode in ("all", "anomaly"):
                        anomaly(train, fixed_test, features, out, a.base * 2)
                finally:
                    fixed_test.unpersist()
        print("RESULTATS :", out.resolve(), flush=True)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
