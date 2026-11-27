"""Real-time crash-severity dashboard (Streamlit).

Driven ONLY by the Kafka consumer: a background `ScoringConsumer` thread reads the topic, validates and
scores each message with the serialized pipeline; this page just renders the consumer's in-memory state
and re-runs itself every few seconds. It never queries the dimensional model.

    streamlit run dashboard/app.py
"""
import sys
import sqlite3
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))   # allow `streamlit run dashboard/app.py` from anywhere

import pandas as pd
import streamlit as st

from src.utils.config import DB_PATH, KAFKA_BOOTSTRAP_SERVERS, KAFKA_CONSUMER_GROUP, KAFKA_TOPIC_ACCIDENTS
from streaming.consumer import ScoringConsumer

st.set_page_config(page_title="Cali Real-Time Crash Severity", layout="wide")
st.title("Cali traffic - real-time crash severity predictions")
st.caption(f"Kafka topic `{KAFKA_TOPIC_ACCIDENTS}` @ {KAFKA_BOOTSTRAP_SERVERS} - every row below was scored by the "
           "serialized model the moment its message was consumed.")


@st.cache_resource
def get_worker() -> ScoringConsumer:
    # separate consumer group so it does not compete with the CLI consumer for partitions
    return ScoringConsumer(group_id=KAFKA_CONSUMER_GROUP + "-dashboard", from_beginning=False).start_background()


worker = get_worker()

with st.sidebar:
    st.header("Controls")
    auto = st.checkbox("Auto-refresh", value=True)
    every = st.slider("Refresh every (s)", 1, 10, 2)
    alert_options = ["HIGH", "MEDIUM", "LOW"]
    if "alert_filter" not in st.session_state:
        st.session_state.alert_filter = alert_options.copy()
    if st.button("Reset dashboard view"):
        # Reset the selection without deleting the consumer's in-memory records.
        st.session_state.alert_filter = alert_options.copy()
    alert_filter = st.multiselect(
        "Alert levels", alert_options, key="alert_filter",
        help="Choose which alert levels appear in the table and charts.",
    )

snap = worker.snapshot()
c = snap["counters"]
if snap["last_error"]:
    st.error(f"Kafka consumer not connected: {snap['last_error']}. Is the broker running (`docker-compose up -d`)?")
elif not snap["connected"]:
    st.info("Connecting to Kafka...")

df = pd.DataFrame(snap["records"])
# The consumer keeps only a rolling in-memory window (500 records). Use the
# persisted prediction table for the alert distribution so rare LOW alerts
# from earlier batches/sessions are not hidden from the bar chart.
try:
    with sqlite3.connect(f"file:{DB_PATH}?mode=ro", uri=True) as conn:
        history_counts = pd.read_sql_query(
            "SELECT nivel_alerta AS alert_level, COUNT(*) AS count "
            "FROM fact_predicciones_streaming GROUP BY nivel_alerta",
            conn,
        ).set_index("alert_level")["count"]
except (sqlite3.Error, pd.errors.DatabaseError):
    history_counts = pd.Series(dtype="int64")

k1, k2, k3, k4, k5 = st.columns(5)
k1.metric("Messages consumed", c["consumed"])
k2.metric("Scored", c["scored"])
k3.metric("Invalid / skipped", c["invalid"])
k4.metric("Predicted severe", int(df["predicted_is_severe"].sum()) if not df.empty else 0)
k5.metric("Avg severe probability", f"{df['severe_probability'].mean():.1%}" if not df.empty else "-")

if df.empty:
    st.info("Waiting for messages... start the producer: `python -m streaming.producer --limit 200 --delay 0.5`")
else:
    view = df[df["alert_level"].isin(alert_filter)]
    left, right = st.columns([2, 1])
    with left:
        st.subheader("Severe probability per consumed event")
        if view.empty:
            st.caption("No records match the selected alert levels.")
        else:
            st.line_chart(view.reset_index(drop=True)["severe_probability"])
    with right:
        st.subheader("Alert levels in saved history")
        st.caption("Counts include predictions saved across previous sessions; the table shows the current consumer window.")
        counts = history_counts.reindex(alert_options, fill_value=0)
        counts = counts.where(counts.index.isin(alert_filter), 0)
        st.bar_chart(counts)
    st.subheader("Live feed (newest first)")
    cols = ["processed_at", "incident_id", "comuna", "clase_accidente", "vehiculos_implicados",
            "hora_hecho", "severe_probability", "predicted_is_severe", "alert_level"]
    if view.empty:
        st.info("No records match the selected alert levels. Select another level or reset the dashboard view.")
    else:
        st.dataframe(view[cols].iloc[::-1], use_container_width=True, height=380)

if snap["invalid"]:
    with st.expander(f"Invalid messages ({len(snap['invalid'])} most recent)"):
        st.json(snap["invalid"][-10:])

if auto:
    time.sleep(every)
    st.rerun()
