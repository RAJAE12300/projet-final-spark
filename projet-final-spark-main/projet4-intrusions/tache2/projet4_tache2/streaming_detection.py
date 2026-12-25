"""Job 4 - Detection d'intrusions avec Spark Structured Streaming."""
import argparse, csv, os, re, time

from pyspark.ml import PipelineModel
from pyspark.ml.feature import IndexToString, StringIndexerModel
from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import MapType, StringType


def norm(name):
    return re.sub(r"[^a-z0-9]", "", name.lower())


def cols(stage, single, multi):
    for name in (multi, single):
        if stage.hasParam(name) and stage.isDefined(name):
            v = stage.getOrDefault(name)
            return list(v) if name == multi else [v]
    return []


def flatten(stage):
    if hasattr(stage, "bestModel"):
        return flatten(stage.bestModel)
    if isinstance(stage, PipelineModel):
        return [s for child in stage.stages for s in flatten(child)]
    return [stage]


class Detector:
    """Charge les PipelineModel du Job 2 et en deduit les colonnes attendues."""

    def __init__(self, paths, label_col="Label", classes=None):
        stages = [s for p in paths for s in flatten(PipelineModel.load(p))]
        # Colonnes liees au label : on remonte depuis le labelCol du classifieur
        labels = {label_col}
        labels |= {s.getOrDefault("labelCol") for s in stages if s.hasParam("labelCol")}
        label_stages = []
        for s in reversed(stages):
            if isinstance(s, StringIndexerModel):
                if set(cols(s, "outputCol", "outputCols")) & labels:
                    labels |= set(cols(s, "inputCol", "inputCols"))
                    label_stages.append(s)
        label_names = {norm(c) for c in labels}
        # Au streaming : ni indexation du label, ni reconversion en texte
        self.stages = [s for s in stages
                       if s not in label_stages and not isinstance(s, IndexToString)]

        self.inputs, self.categories, produced = [], {}, set()
        for s in self.stages:
            for c in cols(s, "inputCol", "inputCols"):
                if c not in produced and c not in self.inputs:
                    self.inputs.append(c)
                    if isinstance(s, StringIndexerModel):
                        multi = s.isDefined("inputCols")
                        self.categories[c] = list(
                            s.labelsArray[s.getInputCols().index(c)] if multi else s.labels)
            produced |= set(cols(s, "outputCol", "outputCols"))
        leak = [c for c in self.inputs if norm(c) in label_names]
        if leak:
            raise ValueError(f"Le label est utilise comme feature : {leak}")
        if not self.inputs:
            raise ValueError("Aucune colonne d'entree trouvee dans le modele")

        final = next((s for s in reversed(self.stages) if s.hasParam("predictionCol")), None)
        if final is None:
            raise ValueError("Aucun classifieur dans le modele charge")
        self.prediction_col = final.getOrDefault("predictionCol")
        self.probability_col = (final.getOrDefault("probabilityCol")
                                if final.hasParam("probabilityCol") else None)
        if classes:
            self.classes = classes
        elif label_stages:
            self.classes = list(label_stages[0].labels)
        else:
            self.classes = ["BENIGN", "ATTACK"]

    def parse(self, raw):
        """raw : colonne texte 'value'. Ajoute les features typees et le motif d'erreur."""
        df = raw.withColumn("m", F.from_json("value", MapType(StringType(), StringType())))
        df = df.withColumn("n", F.transform_keys(
            "m", lambda k, v: F.regexp_replace(F.lower(k), "[^a-z0-9]", "")))

        def field(name):
            key = norm(name)
            found = F.col("n")[key]
            short = re.sub(r"\d+$", "", key)  # colonnes CICIDS dupliquees
            return found if short == key else F.coalesce(found, F.col("n")[short])

        features, problems = [], []
        for c in self.inputs:
            value = F.trim(field(c))
            if c in self.categories:
                value = F.regexp_replace(value, r"\.0$", "")
                known = [re.sub(r"\.0$", "", x) for x in self.categories[c]]
                originals = F.create_map(*[F.lit(x) for pair in zip(known, self.categories[c])
                                           for x in pair])
                typed = originals[value]
                bad = typed.isNull()
            else:
                typed = value.cast("double")
                bad = typed.isNull() | F.isnan(typed) | (F.abs(typed) == float("inf"))
            features.append(typed.alias(c))
            problems.append(F.when(bad, F.lit(c)))

        # Prefixe meta_ : "Protocol" peut etre a la fois une feature et une metadonnee
        sources = {"event_id": "event_id", "event_time": "Timestamp",
                   "published_at": "published_at", "src_ip": "Source IP",
                   "dst_ip": "Destination IP", "protocol": "Protocol", "true_label": "Label"}
        meta = [field(source).alias(f"meta_{name}") for name, source in sources.items()]
        out = df.select("value", "m", *meta, *features,
                        F.concat_ws(",", *problems).alias("bad_fields"))
        error = (F.when(F.col("m").isNull(), F.lit("json_illisible"))
                 .when(F.col("meta_event_id").isNull(), F.lit("event_id_manquant"))
                 .when(F.col("bad_fields") != "",
                       F.concat(F.lit("champs_invalides:"), F.col("bad_fields"))))
        return out.withColumn("error", error).drop("m", "bad_fields")

    def predict(self, valid):
        df = valid
        for s in self.stages:
            df = s.transform(df)
        names = F.array(*[F.lit(c) for c in self.classes])
        predicted = F.element_at(names, F.col(f"`{self.prediction_col}`").cast("int") + 1)
        if self.probability_col:
            from pyspark.ml.functions import vector_to_array
            confidence = F.array_max(vector_to_array(F.col(f"`{self.probability_col}`")))
        else:
            confidence = F.lit(None).cast("double")
        meta = [F.col(f"meta_{c}").alias(c) for c in
                ("event_id", "event_time", "published_at", "src_ip", "dst_ip", "protocol")]
        return df.select(
            *meta,
            predicted.alias("predicted_class"),
            (F.upper(predicted) != "BENIGN").alias("is_suspect"),
            confidence.alias("confidence"), F.col("meta_true_label").alias("true_label"),
            F.date_format(F.current_timestamp(), "yyyy-MM-dd'T'HH:mm:ss.SSSXXX").alias("processed_at"))


def to_kafka(df, bootstrap, topic, key="event_id"):
    (df.select(F.col(key).cast("string").alias("key"),
               F.to_json(F.struct(*df.columns)).alias("value"))
       .write.format("kafka").option("kafka.bootstrap.servers", bootstrap)
       .option("topic", topic).save())


def batch_processor(detector, a):
    fields = ["trigger", "batch_id", "rows", "valid", "invalid", "suspects",
              "processing_s", "rows_per_s", "latency_mean_s", "latency_max_s"]

    def process(batch, batch_id):
        t0 = time.perf_counter()
        parsed = detector.parse(batch).persist()
        total = parsed.count()
        if total == 0:
            parsed.unpersist()
            return
        invalid = parsed.filter("error is not null").select(F.col("meta_event_id").alias("event_id"), "error", "value")
        result = detector.predict(parsed.filter("error is null")).persist()
        latency = (F.col("processed_at").cast("timestamp").cast("double")
                   - F.col("published_at").cast("timestamp").cast("double"))
        s = result.agg(F.count("*").alias("n"),
                       F.sum(F.col("is_suspect").cast("int")).alias("sus"),
                       F.avg(latency).alias("mean"), F.max(latency).alias("max")).first()
        n_invalid = total - s["n"]
        to_kafka(result, a.bootstrap, a.output_topic)
        if n_invalid:
            to_kafka(invalid, a.bootstrap, a.invalid_topic)
        result.filter("is_suspect").show(5, truncate=False)
        elapsed = time.perf_counter() - t0
        row = [a.trigger, batch_id, total, s["n"], n_invalid, s["sus"] or 0, round(elapsed, 3),
               round(total / elapsed, 1), round(s["mean"] or 0, 3), round(s["max"] or 0, 3)]
        new = not os.path.exists(a.metrics)
        with open(a.metrics, "a", newline="") as f:
            w = csv.writer(f)
            if new:
                w.writerow(fields)
            w.writerow(row)
        print(dict(zip(fields, row)), flush=True)
        result.unpersist()
        parsed.unpersist()

    return process


def build_session(with_kafka=True):
    import pyspark
    builder = (SparkSession.builder.appName("ids-job4-detection")
               .config("spark.sql.shuffle.partitions", "3")
               .config("spark.sql.ansi.enabled", "false")
               .config("spark.sql.mapKeyDedupPolicy", "LAST_WIN"))
    if with_kafka:
        scala = "2.13" if int(pyspark.__version__.split(".")[0]) >= 4 else "2.12"
        builder = builder.config(
            "spark.jars.packages",
            f"org.apache.spark:spark-sql-kafka-0-10_{scala}:{pyspark.__version__}")
    return builder.getOrCreate()


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--model", nargs="+", required=True,
                   help="un ou plusieurs PipelineModel, appliques dans l'ordre")
    p.add_argument("--label-col", default="Label")
    p.add_argument("--classes", nargs="+", help="noms des classes dans l'ordre des indices")
    p.add_argument("--bootstrap", default="localhost:9092")
    p.add_argument("--input-topic", default="network-events")
    p.add_argument("--output-topic", default="network-predictions")
    p.add_argument("--invalid-topic", default="network-invalid")
    p.add_argument("--trigger", default="5 seconds")
    p.add_argument("--max-offsets", type=int, default=10000)
    p.add_argument("--starting-offsets", default="latest", choices=["latest", "earliest"])
    p.add_argument("--checkpoint", default="checkpoints/detection")
    p.add_argument("--metrics", default="metrics.csv")
    p.add_argument("--duration", type=int, default=0, help="arret apres N secondes")
    a = p.parse_args()

    spark = build_session()
    spark.sparkContext.setLogLevel("WARN")
    detector = Detector(a.model, a.label_col, a.classes)
    print(f"{len(detector.inputs)} features attendues : {detector.inputs}")
    print(f"Classes : {detector.classes}")

    stream = (spark.readStream.format("kafka")
              .option("kafka.bootstrap.servers", a.bootstrap)
              .option("subscribe", a.input_topic)
              .option("startingOffsets", a.starting_offsets)
              .option("maxOffsetsPerTrigger", a.max_offsets)
              .load()
              .select(F.col("value").cast("string").alias("value")))
    query = (stream.writeStream.foreachBatch(batch_processor(detector, a))
             .trigger(processingTime=a.trigger)
             .option("checkpointLocation", a.checkpoint)
             .start())
    if a.duration:
        query.awaitTermination(a.duration)
        query.stop()
    else:
        query.awaitTermination()


if __name__ == "__main__":
    main()
