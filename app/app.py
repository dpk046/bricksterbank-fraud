"""BricksterBank fraud console: a read-only view over the lakehouse and Lakebase.

Every query goes through one SQL warehouse, so Delta (bricksterbank_lakehouse) and
Lakebase (bricksterbank, registered read-only in Unity Catalog) are read with
the app's own identity, under Unity Catalog permissions and audit. No Postgres
credentials live in the app, and nothing here can write.
"""
import os
import re

import pandas as pd
import streamlit as st
from databricks import sql
from databricks.sdk.core import Config

import console
from flow import STEPS, flow_svg

LAKEHOUSE = os.getenv("LAKEHOUSE_CATALOG", "bricksterbank_lakehouse")
LAKEBASE = os.getenv("LAKEBASE_CATALOG", "bricksterbank")
WAREHOUSE_ID = os.getenv("DATABRICKS_WAREHOUSE_ID")

st.set_page_config(page_title="BricksterBank fraud console", layout="wide")
st.markdown("""<style>
[data-testid="stMetric"] {background:#1A1F27;border:1px solid #2E3542;border-radius:14px;padding:14px 18px}
[data-testid="stMetricLabel"] p {text-transform:uppercase;letter-spacing:.04em;font-size:.78rem;color:#9AA4B2}
</style>""", unsafe_allow_html=True)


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


# ---------------------------------------------------------------- header + batch picker
head, pick, button = st.columns([4, 2, 1])
head.title("BricksterBank fraud console")
if not WAREHOUSE_ID:
    st.error("DATABRICKS_WAREHOUSE_ID is not set: add a SQL warehouse resource named 'sql-warehouse' to the app.")
    st.stop()
try:
    batches = query(f"SELECT DISTINCT batch_id FROM {LAKEHOUSE}.ops.generator_manifest "
                    "ORDER BY batch_id DESC")["batch_id"].tolist()
except Exception:  # noqa: BLE001 - the console still works on all batches
    batches = []
labels = [f"Batch {int(b)}" + (" (latest)" if i == 0 else "") for i, b in enumerate(batches)] + ["All batches"]
choice = pick.selectbox("Show", labels, index=0)
BATCH = None if choice == "All batches" else int(batches[labels.index(choice)])
TXN_LIKE = "%" if BATCH is None else f"txn-b{BATCH:02d}-%"   # txn_ids carry their batch: txn-b04-...
SCOPE = "all batches" if BATCH is None else f"batch {BATCH}"
if button.button("Refresh", type="primary"):
    query.clear()          # drop cached results; every section re-reads now
    st.rerun()
st.caption(f"Read-only · Delta `{LAKEHOUSE}` · Lakebase `{LAKEBASE}` (via Unity Catalog) · "
           f"loaded {pd.Timestamp.now(tz='UTC'):%H:%M:%S} UTC · press Refresh after a demo run")

# One read of the selected batch's decisions; every chart on the console is drawn from it.
J = "get_json_object"
DECISIONS_SQL = f"""
    SELECT a.txn_id, a.card_token, a.decided_at, a.decision, a.score,
           array_join(a.reasons, ', ') AS reasons, a.model_version,
           CAST({J}(a.features_used, '$.amount') AS DOUBLE) AS amount,
           {J}(a.features_used, '$.merchant_country') AS merchant_country,
           {J}(a.features_used, '$.home_country') AS home_country,
           {J}(a.features_used, '$.entry_mode') AS entry_mode,
           {J}(a.features_used, '$.event_ts') AS event_ts,
           CAST({J}(a.latency_ms, '$.db_round_trip_ms') AS DOUBLE)
             + CAST({J}(a.latency_ms, '$.scoring_ms') AS DOUBLE) AS lookup_and_score_ms
    FROM {LAKEBASE}.public.auth_decisions a
    WHERE a.txn_id LIKE ? AND a.decision != 'pending'
    ORDER BY a.decided_at DESC LIMIT 20000"""

tab_console, tab_how, tab_caught, tab_decisions, tab_all, tab_card, tab_queue, tab_health = st.tabs(
    ["Console", "How it works", "Fraud caught", "Decisions", "All batches", "Card lookup", "Review queue",
     "Pipeline health"])

# ---------------------------------------------------------------- console
with tab_console:
    try:
        df = query(DECISIONS_SQL, (TXN_LIKE,))
    except Exception as exc:  # noqa: BLE001
        st.warning(f"Couldn't read decisions: {type(exc).__name__}: {str(exc)[:300]}")
        df = pd.DataFrame()
    if df.empty:
        st.info(f"No decisions for {SCOPE} yet. Run 05_demo, then press Refresh.")
    else:
        flagged = df[df["decision"] != "approve"]
        try:
            caught = query(f"""
                SELECT sum(l.amount) AS fraud_amount,
                       sum(CASE WHEN a.decision != 'approve' THEN l.amount ELSE 0 END) AS stopped
                FROM {LAKEHOUSE}.ops.fraud_labels l JOIN {LAKEBASE}.public.auth_decisions a USING (txn_id)
                WHERE l.txn_id LIKE ?""", (TXN_LIKE,)).iloc[0]
        except Exception:  # noqa: BLE001
            caught = None
        try:
            bench = query(f"""SELECT metric, value FROM {LAKEHOUSE}.ops.benchmark_results
                              WHERE benchmark = 'authorise.total_ms'
                                AND run_id = (SELECT max(run_id) FROM {LAKEHOUSE}.ops.benchmark_results)""")
            p95 = bench.set_index("metric")["value"].get("p95")
            p50 = bench.set_index("metric")["value"].get("p50")
        except Exception:  # noqa: BLE001
            p95 = p50 = None

        k1, k2, k3, k4, k5 = st.columns(5)
        k1.metric("Swipes decided", f"{len(df):,}")
        k1.caption(f"${df['amount'].sum():,.0f} in {SCOPE}")
        k2.metric("Flagged", f"{len(flagged):,}")
        k2.caption(f"{(df['decision'] == 'step_up').sum()} step-up · {(df['decision'] == 'decline').sum()} decline")
        k3.metric("Decision latency p95", f"{p95:.1f} ms" if p95 else "–")
        k3.caption(f"p50 {p50:.1f} ms · latest benchmark" if p50 else "run 06 for the benchmark")
        if caught is not None and caught["fraud_amount"]:
            k4.metric("Fraud $ stopped at swipe", f"{caught['stopped'] / caught['fraud_amount']:.0%}")
            k4.caption(f"${caught['stopped']:,.0f} of ${caught['fraud_amount']:,.0f} planted")
        else:
            k4.metric("Fraud $ stopped at swipe", "–")
            k4.caption("no labels for this selection")
        k5.metric("Lakebase + scoring p95", f"{df['lookup_and_score_ms'].quantile(0.95):.1f} ms")
        k5.caption("per swipe, from the decision record")

        left, right = st.columns([3, 2])
        with left:
            st.markdown("**Where flagged swipes happen** · arcs run from the card's home country")
            st.plotly_chart(console.fraud_map(df), config={"displayModeBar": False})
        with right:
            st.markdown("**Top risky corridors**")
            st.dataframe(console.corridors_table(df), hide_index=True,
                         column_config={"flagged_amount": st.column_config.NumberColumn("flagged $", format="$%.0f")})
            st.markdown("**Latest decisions**")
            for r in df.head(5).itertuples():
                badge = {"approve": "🟢 Approve", "step_up": "🟠 Step-up", "decline": "🔴 Decline"}[r.decision]
                st.markdown(f"**${r.amount:,.2f}** {r.home_country} → {r.merchant_country} · {r.entry_mode} · "
                            f"{badge}  \n<span style='color:#8A94A3;font-size:.85rem'>score {r.score:.0f} · "
                            f"{r.reasons or 'no flags'} · {r.lookup_and_score_ms:.1f} ms</span>",
                            unsafe_allow_html=True)

        c1, c2 = st.columns(2)
        with c1:
            st.markdown("**Swipes by event time** · per minute, by decision")
            st.plotly_chart(console.volume_chart(df), config={"displayModeBar": False})
        with c2:
            st.markdown("**Score distribution** · where the thresholds cut")
            st.plotly_chart(console.score_histogram(df), config={"displayModeBar": False})

        st.markdown("**Flagged swipes** · step-up and decline")
        st.dataframe(flagged[["decided_at", "txn_id", "amount", "home_country", "merchant_country", "entry_mode",
                              "decision", "score", "reasons"]].head(200), hide_index=True,
                     column_config={"amount": st.column_config.NumberColumn("amount", format="$%.2f")})

# ---------------------------------------------------------------- how it works
with tab_how:
    if "step" not in st.session_state:
        st.session_state.step = 0
    b1, b2, b3, _ = st.columns([1, 1.3, 1.3, 6])
    if b1.button("Back", disabled=st.session_state.step == 0):
        st.session_state.step -= 1
    if b2.button("Next step", type="primary", disabled=st.session_state.step == len(STEPS) - 1):
        st.session_state.step += 1
    autoplay = b3.toggle("Auto-play")

    @st.fragment(run_every=2.5 if autoplay else None)
    def flow():
        if autoplay:
            st.session_state.step = (st.session_state.step + 1) % len(STEPS)
        title, text, *_ = STEPS[st.session_state.step]
        st.markdown(f"#### {st.session_state.step + 1}/{len(STEPS)} · {title}")
        st.caption(text)
        st.markdown(f'<div style="max-width:1150px">{flow_svg(st.session_state.step)}</div>',
                    unsafe_allow_html=True)
    flow()

# ---------------------------------------------------------------- fraud caught (labels)
with tab_caught:
    show(f"Planted frauds caught at the swipe, {SCOPE}", f"""
        SELECT coalesce(l.fraud_type, 'TOTAL') AS fraud_type, count(*) AS labelled,
               count_if(a.decision != 'approve') AS caught_at_swipe,
               round(sum(l.amount), 2) AS fraud_amount,
               round(sum(CASE WHEN a.decision != 'approve' THEN l.amount ELSE 0 END), 2) AS stopped_at_swipe
        FROM {LAKEHOUSE}.ops.fraud_labels l
        JOIN {LAKEBASE}.public.auth_decisions a USING (txn_id)
        WHERE l.txn_id LIKE ?
        GROUP BY ROLLUP (l.fraud_type) ORDER BY fraud_type = 'TOTAL', fraud_type""", (TXN_LIKE,),
         note="Caught = anything but approve (step-up or decline). Labels come from the generator.")

# ---------------------------------------------------------------- decisions by status
with tab_decisions:
    status = st.radio("Decision", ["decline", "step_up", "approve"], horizontal=True,
                      format_func=console.NAMES.get)
    show(f"{console.NAMES[status]} swipes, {SCOPE}", f"""
        SELECT a.txn_id, a.card_token, a.decided_at,
               CAST(get_json_object(a.features_used, '$.amount') AS DOUBLE) AS amount,
               round(a.score, 1) AS score, array_join(a.reasons, ', ') AS reasons, a.model_version
        FROM {LAKEBASE}.public.auth_decisions a
        WHERE a.decision = ? AND a.txn_id LIKE ?
        ORDER BY a.decided_at DESC LIMIT 500""", (status, TXN_LIKE),
         note="One table in Lakebase, filtered by decision: no copies to keep in sync.")

# ---------------------------------------------------------------- all batches (stream re-score)
with tab_all:
    st.caption("Every batch so far, re-scored by the stream on complete features.")
    show("Catch rate by fraud type", f"SELECT * FROM {LAKEHOUSE}.gold.fraud_catch_rate ORDER BY fraud_type")
    show("Impact on genuine customers", f"SELECT * FROM {LAKEHOUSE}.gold.fraud_genuine_impact",
         note="Policy declines (inactive cards) are shown apart from false declines.")

# ---------------------------------------------------------------- card lookup
with tab_card:
    try:
        recent = query(f"""SELECT card_token, max(decided_at) AS last_seen
                           FROM {LAKEBASE}.public.auth_decisions WHERE txn_id LIKE ?
                           GROUP BY card_token ORDER BY last_seen DESC LIMIT 20""", (TXN_LIKE,))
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

# ---------------------------------------------------------------- review queue
with tab_queue:
    show(f"Review queue, {SCOPE}: the switch approved, the stream's re-score disagrees", f"""
        SELECT txn_id, card_token, event_ts, amount, switch_decision, decision AS stream_decision,
               score, array_join(reasons, ', ') AS reasons, flagged_at
        FROM {LAKEHOUSE}.fraud.review_flags
        WHERE txn_id LIKE ?
        ORDER BY score DESC, event_ts DESC LIMIT 100""", (TXN_LIKE,),
         note="Highest score first: the investigators' work list.")

# ---------------------------------------------------------------- pipeline health
with tab_health:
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
