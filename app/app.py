"""BricksterBank fraud console: a read-only view over the lakehouse and Lakebase.

Every query goes through one SQL warehouse, so Delta (bricksterbank_lakehouse) and
Lakebase (bricksterbank_lakebase, registered read-only in Unity Catalog) are read with
the app's own identity, under Unity Catalog permissions and audit. No Postgres
credentials live in the app, and nothing here can write.
"""
import os
import re

import pandas as pd
import streamlit as st
from databricks import sql
from databricks.sdk.core import Config

LAKEHOUSE = os.getenv("LAKEHOUSE_CATALOG", "bricksterbank_lakehouse")
LAKEBASE = os.getenv("LAKEBASE_CATALOG", "bricksterbank_lakebase")
WAREHOUSE_ID = os.getenv("DATABRICKS_WAREHOUSE_ID")

st.set_page_config(page_title="BricksterBank fraud console", layout="wide")


@st.cache_resource
def connection():
    cfg = Config()  # the app's service principal, injected by Databricks Apps
    return sql.connect(server_hostname=cfg.host,
                       http_path=f"/sql/1.0/warehouses/{WAREHOUSE_ID}",
                       credentials_provider=lambda: cfg.authenticate)


@st.cache_data(ttl=5, show_spinner=False)
def query(statement: str, params: tuple = ()) -> pd.DataFrame:
    with connection().cursor() as cur:
        cur.execute(statement, list(params))
        return cur.fetchall_arrow().to_pandas()


def show(title: str, statement: str, params: tuple = (), note: str = ""):
    """Run one query and display it; a failure stays inside its own section."""
    st.markdown(f"**{title}**")
    try:
        df = query(statement, params)
        if df.empty:
            st.caption("No rows yet.")
        else:
            st.dataframe(df, hide_index=True)
        if note:
            st.caption(note)
        return df
    except Exception as exc:  # noqa: BLE001 - shown to the operator, not swallowed
        st.warning(f"Couldn't read this section: {type(exc).__name__}: {str(exc)[:300]}")
        return pd.DataFrame()


head, button = st.columns([5, 1])
head.title("BricksterBank fraud console")
if button.button("Refresh", type="primary"):
    query.clear()          # drop cached results; every section re-reads now
    st.rerun()
st.caption(f"Read-only. Delta: `{LAKEHOUSE}` · Lakebase: `{LAKEBASE}` (via Unity Catalog) · "
           f"Live decisions update every 5 s; press Refresh for everything · loaded {pd.Timestamp.now(tz='UTC'):%H:%M:%S} UTC")
if not WAREHOUSE_ID:
    st.error("DATABRICKS_WAREHOUSE_ID is not set: add a SQL warehouse resource named 'sql-warehouse' to the app.")
    st.stop()

overview, decisions, approved, stepped_up, declined, card, queue, health = st.tabs(
    ["Overview", "Live decisions", "Approved", "Step-up", "Declined", "Card lookup", "Review queue", "Pipeline health"])

with overview:
    try:
        catch = query(f"SELECT * FROM {LAKEHOUSE}.gold.fraud_catch_rate")
        total = catch[catch["fraud_type"] == "TOTAL"]
        if not total.empty:
            t = total.iloc[0]
            c1, c2, c3 = st.columns(3)
            c1.metric("Frauds flagged", f"{int(t['flagged'])} of {int(t['labelled'])}")
            c2.metric("Fraud dollars flagged",
                      f"${t['flagged_amount']:,.0f} of ${t['labelled_amount']:,.0f}")
            c3.metric("Frauds missed", int(t["missed"]))
    except Exception as exc:  # noqa: BLE001
        st.warning(f"Catch-rate summary unavailable: {type(exc).__name__}")
    show("Catch rate by fraud type", f"SELECT * FROM {LAKEHOUSE}.gold.fraud_catch_rate ORDER BY fraud_type",
         note="Stream re-score on complete features, against the generator's planted frauds: a proxy for the hot path.")
    show("Impact on genuine customers", f"SELECT * FROM {LAKEHOUSE}.gold.fraud_genuine_impact",
         note="Policy declines (inactive cards) are shown apart from false declines.")

@st.fragment(run_every=5)
def live_decisions():
    st.caption(f"as of {pd.Timestamp.now(tz='UTC'):%H:%M:%S} UTC")
    show("Latest decisions: at the swipe (Lakebase) next to the stream's re-score (Delta)", f"""
        SELECT a.txn_id, a.decided_at, a.decision AS at_swipe, a.score AS swipe_score,
               array_join(a.reasons, ', ') AS swipe_reasons,
               s.switch_decision, s.decision AS stream_rescore, s.score AS stream_score,
               f.txn_id IS NOT NULL AS in_review_queue
        FROM {LAKEBASE}.public.auth_decisions a
        LEFT JOIN {LAKEHOUSE}.fraud.transaction_scores s USING (txn_id)
        LEFT JOIN {LAKEHOUSE}.fraud.review_flags f USING (txn_id)
        ORDER BY a.decided_at DESC LIMIT 50""",
         note="One query across both catalogs: the decision record in Lakebase, the re-score in Delta. "
              "The re-score fills in once the stream has run.")
    show("Decisions in the last hour", f"""
        SELECT decision, count(*) AS decisions, round(avg(score), 1) AS avg_score
        FROM {LAKEBASE}.public.auth_decisions
        WHERE decided_at > current_timestamp() - INTERVAL 1 HOUR
        GROUP BY decision ORDER BY decisions DESC""")


with decisions:
    live_decisions()

for tab, decision, label in ((approved, "approve", "approved"), (stepped_up, "step_up", "sent to step-up"),
                             (declined, "decline", "declined")):
    with tab:
        show(f"Latest swipes {label} at the swipe", f"""
            SELECT txn_id, card_token, decided_at, round(score, 1) AS score,
                   array_join(reasons, ', ') AS reasons, model_version
            FROM {LAKEBASE}.public.auth_decisions
            WHERE decision = ?
            ORDER BY decided_at DESC LIMIT 200""", (decision,),
             note="One table in Lakebase, filtered by decision: no copies to keep in sync.")

with card:
    try:
        recent = query(f"""SELECT card_token, max(decided_at) AS last_seen
                           FROM {LAKEBASE}.public.auth_decisions
                           GROUP BY card_token ORDER BY last_seen DESC LIMIT 20""")
        choices = recent["card_token"].tolist()
    except Exception:  # noqa: BLE001 - the text box still works
        choices = []
    picked = st.selectbox("Recently decided cards", [""] + choices)
    typed = st.text_input("Or paste a card token", value=picked)
    token = typed.strip()
    if token and not re.fullmatch(r"[0-9a-fA-F]{16,128}|[A-Za-z0-9_-]{3,128}", token):
        st.error("That doesn't look like a card token.")
    elif token:
        p = (token,)
        show("Profile", f"SELECT * FROM {LAKEBASE}.public.card_profiles WHERE card_token = ?", p)
        show("Stream features and risk score (Lakebase)",
             f"SELECT * FROM {LAKEBASE}.public.card_features WHERE card_token = ?", p)
        show("Burst counter (Lakebase, written by each decision)",
             f"SELECT * FROM {LAKEBASE}.public.card_counters WHERE card_token = ?", p)
        show("Decisions at the swipe", f"""
            SELECT txn_id, decided_at, decision, score, array_join(reasons, ', ') AS reasons, model_version
            FROM {LAKEBASE}.public.auth_decisions WHERE card_token = ?
            ORDER BY decided_at DESC LIMIT 50""", p)
        show("Recent events (Delta)", f"""
            SELECT txn_id, event_ts, amount, merchant_country, entry_mode
            FROM {LAKEHOUSE}.fraud.card_events WHERE card_token = ?
            ORDER BY event_ts DESC LIMIT 50""", p)

with queue:
    show("Review queue: the switch approved, the stream's re-score disagrees", f"""
        SELECT txn_id, card_token, event_ts, amount, switch_decision, decision AS stream_decision,
               score, array_join(reasons, ', ') AS reasons, flagged_at
        FROM {LAKEHOUSE}.fraud.review_flags
        ORDER BY score DESC, event_ts DESC LIMIT 100""",
         note="Highest score first: the investigators' work list.")

with health:
    show("Latest batches per job", f"""
        SELECT job, batch_id, rows_in, rows_written, cards_upserted, rows_scored, flags_written,
               round(duration_s, 2) AS duration_s, processed_at
        FROM {LAKEHOUSE}.ops.pipeline_health
        ORDER BY processed_at DESC LIMIT 20""")
    show("Quarantine by reason", f"""
        SELECT dq_reason, count(*) AS rows FROM {LAKEHOUSE}.silver.transactions_quarantine
        GROUP BY dq_reason ORDER BY rows DESC""")
    show("Latest benchmark run", f"""
        SELECT benchmark, metric, round(value, 2) AS value, unit, n, measured_at
        FROM {LAKEHOUSE}.ops.benchmark_results
        WHERE run_id = (SELECT max(run_id) FROM {LAKEHOUSE}.ops.benchmark_results)
        ORDER BY benchmark, metric""")
