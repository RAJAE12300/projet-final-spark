from pathlib import Path
from datetime import datetime

import pandas as pd
import streamlit as st

st.set_page_config(page_title="IDS | Supervision réseau", page_icon="🛡️", layout="wide")

st.markdown("""
<style>
.stApp { background: #f5f7fa; }
[data-testid="stMetric"] { background:white; border:1px solid #e0e7ef; border-radius:12px; padding:16px; }
[data-testid="stMetricValue"] { color:#163b58; }
.block-container { padding-top:2rem; }
</style>
""", unsafe_allow_html=True)

st.title("Supervision des intrusions")
st.write("Historique des prédictions · Kafka / Spark Structured Streaming / HDFS")
file = Path("extensions/results/dashboard.parquet")
if not file.is_file():
    st.warning("Aucune capture HDFS exportée. Exécuter extensions/export_dashboard.py depuis projet4-intrusions.")
    st.stop()


@st.cache_data
def load(path, modified):
    df = pd.read_parquet(path)
    df["time"] = pd.to_datetime(df["published_at"], errors="coerce", utc=True, format="mixed")
    return df


if st.button("Actualiser l'affichage"):
    st.cache_data.clear()
    st.rerun()

data = load(str(file), file.stat().st_mtime)
st.caption(f"Snapshot local : {datetime.fromtimestamp(file.stat().st_mtime):%d/%m/%Y %H:%M:%S} · {len(data):,} lignes exportées · heures UTC")
valid = data[data["validation_error"].isna()].copy()
valid = valid[valid["time"].notna()]
if valid.empty:
    st.warning("Aucune prédiction valide avec une date exploitable.")
    st.stop()

st.sidebar.header("Filtres")
min_day, max_day = valid["time"].min().date(), valid["time"].max().date()
dates = st.sidebar.date_input("Période UTC", value=(min_day, max_day), min_value=min_day, max_value=max_day)
if isinstance(dates, tuple) and len(dates) == 2:
    start, end = dates
else:
    start, end = min_day, max_day
min_time = st.sidebar.time_input("Heure de début UTC", value=datetime.strptime("00:00", "%H:%M").time())
max_time = st.sidebar.time_input("Heure de fin UTC", value=datetime.strptime("23:59:59", "%H:%M:%S").time())
start_ts = pd.Timestamp(datetime.combine(start, min_time), tz="UTC")
end_ts = pd.Timestamp(datetime.combine(end, max_time), tz="UTC") + pd.Timedelta(seconds=1)
classes = sorted(valid["predicted_class"].dropna().unique())
chosen = st.sidebar.multiselect("Classes prédites", classes, default=classes)
source = st.sidebar.text_input("Adresse IP source (contient)")
subset = valid[(valid["time"] >= start_ts) & (valid["time"] < end_ts) & valid["predicted_class"].isin(chosen)].copy()
if source:
    subset = subset[subset["src_ip"].fillna("").str.contains(source, regex=False)]
suspect = subset["is_suspect"].fillna(False).astype(bool)
total, attacks = len(subset), int(suspect.sum())
normal = total - attacks
c1, c2, c3, c4 = st.columns(4)
c1.metric("Événements analysés", f"{total:,}")
c2.metric("Trafic normal", f"{normal:,}")
c3.metric("Alertes suspectes", f"{attacks:,}")
c4.metric("Part suspecte", f"{100*attacks/total if total else 0:.2f} %")
st.caption(f"Snapshot complet : {data['validation_error'].notna().sum()} prédictions invalides. "
           f"Sélection : {subset['alert_id'].duplicated().sum()} doublons potentiels.")
if subset.empty:
    st.info("Aucune prédiction pour les filtres sélectionnés.")
    st.stop()

st.subheader("Évolution par fenêtre temporelle")
bucket = st.selectbox("Fenêtre d'agrégation", ["10s", "30s", "1min", "5min"])
timed = subset.assign(suspects=suspect.astype(int), normaux=(~suspect).astype(int))
trend = timed.set_index("time")[["normaux", "suspects"]].resample(bucket).sum()
st.line_chart(trend, color=["#26867e", "#d05b41"], use_container_width=True)

left, right = st.columns(2)
with left:
    st.subheader("Classes prédites")
    st.bar_chart(subset["predicted_class"].value_counts(), color="#228983")
with right:
    st.subheader("Sources des alertes")
    ips = subset.loc[suspect, "src_ip"].fillna("INCONNUE").replace("", "INCONNUE").value_counts().head(10)
    if ips.empty:
        st.info("Aucune alerte dans cette sélection.")
    else:
        st.bar_chart(ips, color="#d05b41")

st.subheader("Alertes récentes")
alerts = subset.loc[suspect, ["time", "src_ip", "dst_ip", "protocol", "predicted_class", "confidence"]]
st.dataframe(alerts.sort_values("time", ascending=False), use_container_width=True, hide_index=True)
st.download_button("Exporter la sélection CSV", subset.to_csv(index=False).encode("utf-8"),
                   file_name="ids_selection.csv", mime="text/csv")
