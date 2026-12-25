"""Job 3 - Producteur Kafka : rejoue des flux CICIDS2017 en JSON dans network-events."""
import argparse, csv, glob, hashlib, json, os, random, sys, time
from datetime import datetime, timezone

REQUIRED_META = ("Source IP", "Destination IP", "Protocol")


def list_files(path):
    if os.path.isfile(path):
        return [path]
    files = sorted(f for ext in ("csv", "parquet")
                   for f in glob.glob(os.path.join(path, "**", f"*.{ext}"), recursive=True))
    if not files:
        sys.exit(f"Aucun fichier CSV ou Parquet dans {path}")
    return files


def unique_names(header):
    """Supprime les espaces de CICIDS2017 et numerote les colonnes en double (.1, .2)."""
    seen, names = {}, []
    for h in header:
        h = h.strip()
        n = seen.get(h, 0)
        seen[h] = n + 1
        names.append(f"{h}.{n}" if n else h)
    return names


def read_rows(path):
    """Genere (identifiant_stable, ligne). L'identifiant depend du fichier et du rang."""
    for f in list_files(path):
        name = os.path.basename(f)
        if f.endswith(".parquet"):
            import pyarrow.parquet as pq
            rows = (r for b in pq.ParquetFile(f).iter_batches(5000) for r in b.to_pylist())
            handle = None
        else:
            handle = open(f, newline="", encoding="utf-8-sig", errors="replace")
            reader = csv.reader(handle)
            names = unique_names(next(reader, []))
            rows = (dict(zip(names, r)) for r in reader)
        for i, row in enumerate(rows):
            row = {k.strip(): v for k, v in row.items()}
            if all(v in ("", None) for v in row.values()):
                continue  # lignes vides presentes dans certains CSV
            yield hashlib.sha1(f"{name}:{i}".encode()).hexdigest()[:20], row
        if handle:
            handle.close()


def label_of(row):
    return next((str(v).strip() for k, v in row.items() if k.lower() == "label"), None)


def mixed_rows(path, attack_ratio, per_label):
    """Echantillon par classe (reservoir), puis tirage avec la proportion d'attaques voulue."""
    pools, seen = {}, {}
    for item in read_rows(path):
        lab = label_of(item[1])
        if lab is None:
            sys.exit("--attack-ratio a besoin d'une colonne Label dans les donnees")
        seen[lab] = seen.get(lab, 0) + 1
        pool = pools.setdefault(lab, [])
        if len(pool) < per_label:
            pool.append(item)
        else:
            j = random.randrange(seen[lab])
            if j < per_label:
                pool[j] = item
    attacks = [l for l in pools if l.upper() != "BENIGN"]
    if "BENIGN" not in pools or not attacks:
        sys.exit(f"--attack-ratio demande du trafic BENIGN et des attaques, trouve : {list(pools)}")
    while True:
        lab = random.choice(attacks) if random.random() < attack_ratio else "BENIGN"
        yield random.choice(pools[lab])


def to_event(event_id, row, keep_label):
    event = {k: (v.strip() if isinstance(v, str) else v)
             for k, v in row.items() if keep_label or k.lower() != "label"}
    event["event_id"] = event_id
    event["published_at"] = datetime.now(timezone.utc).isoformat(timespec="milliseconds")
    return event


def corrupt(payload, event):
    """Fabrique un evenement invalide pour tester la gestion d'erreurs du Job 4."""
    kind = random.choice(("json", "champ", "valeur"))
    if kind == "json":
        return payload[: len(payload) // 2]
    bad = dict(event)
    key = "Flow Duration" if "Flow Duration" in bad else next(iter(bad))
    if kind == "champ":
        bad.pop(key)
    else:
        bad[key] = "Infinity"
    return json.dumps(bad, default=str)


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--data", required=True, help="fichier ou dossier CSV / Parquet")
    p.add_argument("--bootstrap", default="localhost:9092")
    p.add_argument("--topic", default="network-events")
    p.add_argument("--rate", type=float, default=50, help="evenements par seconde")
    p.add_argument("--max-events", type=int, default=0, help="0 = pas de limite")
    p.add_argument("--attack-ratio", type=float, help="0..1, simule un melange benin/attaques")
    p.add_argument("--per-label", type=int, default=2000)
    p.add_argument("--invalid-ratio", type=float, default=0.0)
    p.add_argument("--keep-label", action="store_true",
                   help="envoie Label pour evaluer (jamais utilise comme feature)")
    p.add_argument("--dry-run", action="store_true", help="affiche le JSON sans Kafka")
    a = p.parse_args()
    if a.rate <= 0:
        p.error("--rate doit etre positif")

    rows = (mixed_rows(a.data, a.attack_ratio, a.per_label)
            if a.attack_ratio is not None else read_rows(a.data))
    producer = None
    if not a.dry_run:
        from kafka import KafkaProducer
        producer = KafkaProducer(bootstrap_servers=a.bootstrap, acks="all", retries=5, linger_ms=20)

    errors = []
    sent, start = 0, time.monotonic()
    try:
        for event_id, row in rows:
            if sent == 0:
                missing = [c for c in REQUIRED_META if c not in row]
                if missing:
                    print(f"ATTENTION : colonnes absentes {missing}. Les Jobs 5 et 6 en ont besoin "
                          "(utiliser GeneratedLabelledFlows).", file=sys.stderr)
            event = to_event(event_id, row, a.keep_label)
            payload = json.dumps(event, default=str)
            if random.random() < a.invalid_ratio:
                payload = corrupt(payload, event)
            if producer:
                producer.send(a.topic, key=event_id.encode(), value=payload.encode()
                              ).add_errback(errors.append)
            else:
                print(payload)
            sent += 1
            if a.max_events and sent >= a.max_events:
                break
            if sent % max(1, int(a.rate * 5)) == 0:
                print(f"{sent} envoyes, debit reel {sent / (time.monotonic() - start):.1f}/s, "
                      f"erreurs {len(errors)}", file=sys.stderr)
            time.sleep(max(0, start + sent / a.rate - time.monotonic()))
    except KeyboardInterrupt:
        pass
    finally:
        if producer:
            producer.flush()
            producer.close()
        print(f"Termine : {sent} evenements, {len(errors)} echecs d'envoi", file=sys.stderr)


if __name__ == "__main__":
    main()
