"""Teste producteur -> validation -> prediction sans broker Kafka.
Lancer depuis la racine : python tests/test_offline.py"""
import json, os, subprocess, sys, tempfile

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
from streaming_detection import Detector, build_session

with tempfile.TemporaryDirectory() as tmp:
    subprocess.run([sys.executable, f"{ROOT}/make_demo_model.py", "--out", tmp], check=True)
    out = subprocess.run(
        [sys.executable, f"{ROOT}/producer.py", "--data", f"{tmp}/flows.csv", "--dry-run",
         "--rate", "10000", "--max-events", "200", "--attack-ratio", "0.4", "--keep-label"],
        check=True, capture_output=True, text=True).stdout.split("\n")
    good = [l for l in out if l]
    assert len(good) == 200
    base = json.loads(good[0])

    def variant(event_id, **changes):
        e = dict(base, event_id=event_id)
        for k, v in changes.items():
            k = k.replace("_", " ")
            if v is None:
                e.pop(k)
            else:
                e[k] = v
        return json.dumps(e)

    bad = ["{pas du json", variant("inf", Flow_Duration="Infinity"),
           variant("abc", Flow_Duration="abc"), variant("nan", Flow_Duration="NaN"),
           variant("absent", SYN_Flag_Count=None)]

    spark = build_session(with_kafka=False)
    spark.sparkContext.setLogLevel("ERROR")
    detector = Detector([f"{tmp}/model"])
    assert detector.inputs == ["Flow Duration", "Total Fwd Packets", "SYN Flag Count"]
    parsed = detector.parse(spark.createDataFrame([(l,) for l in good + bad], ["value"])).cache()
    errors = parsed.filter("error is not null").select("error").collect()
    result = detector.predict(parsed.filter("error is null"))
    rows = result.collect()
    assert len(rows) == 200 and len(errors) == 5, (len(rows), errors)
    assert all(r.event_id and r.src_ip and 0 <= r.confidence <= 1 for r in rows)
    accuracy = sum(r.predicted_class == r.true_label for r in rows) / len(rows)
    assert accuracy > 0.9, accuracy
    result.show(3, truncate=False)
    for e in errors:
        print(e.error)
    print(f"OK : 200 predictions, 5 rejets, accord sur donnees jouet {accuracy:.2f}")
    spark.stop()
