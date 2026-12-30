"""Synchronous authorisation hot path for BricksterBank (shared by 06_demo and 07_benchmarks).

Same logic as 04_authorise_demo, packaged as a module so the demo and the benchmarks call
one implementation:

* one Lakebase round trip: authorise_lookup() returns a stored decision for a retried txn_id,
  or registers the tap (register_tap) and reads profile + stream features
* score with the @champion rules model, loaded once
* one insert into auth_decisions (ON CONFLICT DO NOTHING keeps a concurrent winner)
* any DB error, statement timeout (100 ms) or pool wait over 100 ms -> stand-in decision

The Lakebase tables and the register_tap / authorise_lookup functions are created by
04_authorise_demo; this module only uses them.
"""

import time
from datetime import datetime, timezone

import psycopg
import psycopg_pool
from psycopg.rows import dict_row
from psycopg.types.json import Json

ENDPOINT = "projects/bricksterbank-fraud/branches/production/endpoints/primary"
DBNAME = "databricks_postgres"
MODEL_NAME = "bricksterbank_lakehouse.fraud.fraud_rules"
CARD_PRESENT_MODES = {"chip", "contactless", "magstripe"}
TIMESTAMP_FEATURE_KEYS = ("event_ts", "last_tap_ts", "features_updated_at", "features_as_of")

LOOKUP_SQL = """
SELECT * FROM authorise_lookup(
    %(txn_id)s, %(card_token)s, %(merchant_id)s,
    %(event_ts)s, %(merchant_country)s, %(card_present)s
)
"""

INSERT_DECISION_SQL = """
INSERT INTO auth_decisions
    (txn_id, card_token, decision, score, reasons, features_used, model_version, latency_ms)
VALUES (%(txn_id)s, %(card_token)s, %(decision)s, %(score)s, %(reasons)s,
        %(features_used)s, %(model_version)s, %(latency_ms)s)
ON CONFLICT (txn_id) DO NOTHING
"""


def connect(workspace_client, statement_timeout_ms=100, max_size=5):
    """Open a Lakebase pool with a freshly minted OAuth token (never printed or returned)."""
    username = workspace_client.current_user.me().user_name
    host = workspace_client.api_client.do(
        "GET", f"/api/2.0/postgres/{ENDPOINT}")["status"]["hosts"]["host"]
    token = workspace_client.api_client.do(
        "POST", "/api/2.0/postgres/credentials", body={"endpoint": ENDPOINT})["token"]
    assert token, "no Lakebase token issued"
    pool = psycopg_pool.ConnectionPool(
        min_size=1, max_size=max_size,
        kwargs={
            "host": host, "port": 5432, "dbname": DBNAME,
            "user": username, "password": token, "sslmode": "require",
            "options": f"-c statement_timeout={int(statement_timeout_ms)}",
        },
        open=True,
    )
    pool.wait()
    return pool


def load_champion():
    """Load bricksterbank_lakehouse.fraud.fraud_rules@champion once; returns (model, version)."""
    import mlflow.pyfunc
    from mlflow import MlflowClient
    version = str(MlflowClient().get_model_version_by_alias(MODEL_NAME, "champion").version)
    model = mlflow.pyfunc.load_model(f"models:/{MODEL_NAME}/{version}")
    return model, version


def _naive_utc(value):
    """Naive-UTC datetime for the pyfunc input, matching the 03b parity convention."""
    if value is None:
        return None
    if value.tzinfo is None:
        return value
    return value.astimezone(timezone.utc).replace(tzinfo=None)


class HotPath:
    """authorise() bound to one Lakebase pool and one champion model version."""

    def __init__(self, pool, champion, model_version, pool_wait_s=0.1):
        self.pool = pool
        self.champion = champion
        self.model_version = str(model_version)
        self.pool_wait_s = pool_wait_s

    def _score(self, features):
        # The champion's PythonModel is called directly: the DataFrame signature layer turns
        # None into NaN, and NaN counts as a present profile field, which would stop
        # unknown_card from firing (same reasoning as 04_authorise_demo).
        naive = {**features,
                 **{key: _naive_utc(features.get(key)) for key in TIMESTAMP_FEATURE_KEYS}}
        prediction = self.champion._model_impl.python_model.predict(None, naive)
        record = prediction.iloc[0].to_dict() if hasattr(prediction, "iloc") else prediction[0]
        return {"decision": record["decision"], "score": float(record["score"]),
                "reasons": list(record["reasons"])}

    def authorise(self, request: dict) -> dict:
        """Decide one swipe: replay-safe, one lookup round trip plus one insert."""
        total_start = time.perf_counter()
        txn_id = request["txn_id"]
        card_token = request["card_token"]
        amount = float(request["amount"])
        entry_mode = str(request.get("entry_mode") or "")
        event_ts = request["event_ts"]
        if isinstance(event_ts, str):
            event_ts = datetime.fromisoformat(event_ts.replace("Z", "+00:00"))
        if event_ts.tzinfo is None:
            event_ts = event_ts.replace(tzinfo=timezone.utc)
        try:
            with self.pool.connection(timeout=self.pool_wait_s) as conn:
                db_start = time.perf_counter()
                with conn.cursor(row_factory=dict_row) as cur:
                    cur.execute(LOOKUP_SQL, {
                        "txn_id": txn_id,
                        "card_token": card_token,
                        "merchant_id": request["merchant_id"],
                        "event_ts": event_ts,
                        "merchant_country": request["merchant_country"],
                        "card_present": entry_mode.casefold() in CARD_PRESENT_MODES,
                    })
                    row = cur.fetchone()
                db_ms = (time.perf_counter() - db_start) * 1000

                if row["is_replay"]:
                    return {
                        "decision": row["decision"],
                        "score": float(row["score"]),
                        "reasons": list(row["reasons"] or []),
                        "model_version": row["model_version"],
                        "latency_ms": {"db_round_trip_ms": round(db_ms, 2),
                                       "total_ms": round((time.perf_counter() - total_start) * 1000, 2)},
                        "replayed": True,
                        "tap_count": None,
                    }

                features = {
                    "amount": amount,
                    "entry_mode": entry_mode,
                    "merchant_country": request["merchant_country"],
                    "event_ts": event_ts,
                    "home_country": row["home_country"],
                    "card_status": row["card_status"],
                    "avg_spend_30d": row["avg_spend_30d"],
                    "risk_tier": row["risk_tier"],
                    "txn_count_10m": row["txn_count_10m"] or 0,
                    "countries_1h": row["countries_1h"] or 0,
                    "burst_count_60s": row["tap_count"],
                    "last_country": row["prev_country"],
                    "last_tap_ts": row["prev_tap_ts"],
                    "features_updated_at": row["features_updated_at"],
                    "features_as_of": row["features_as_of"],
                }
                scoring_start = time.perf_counter()
                scored = self._score(features)
                scoring_ms = (time.perf_counter() - scoring_start) * 1000

                write_start = time.perf_counter()
                features_json = {key: value.isoformat() if isinstance(value, datetime) else value
                                 for key, value in features.items()}
                with conn.cursor() as cur:
                    cur.execute(INSERT_DECISION_SQL, {
                        "txn_id": txn_id,
                        "card_token": card_token,
                        "decision": scored["decision"],
                        "score": scored["score"],
                        "reasons": scored["reasons"],
                        "features_used": Json(features_json),
                        "model_version": self.model_version,
                        "latency_ms": Json({"db_round_trip_ms": round(db_ms, 2),
                                            "scoring_ms": round(scoring_ms, 2)}),
                    })
                write_ms = (time.perf_counter() - write_start) * 1000
            total_ms = (time.perf_counter() - total_start) * 1000
            return {
                "decision": scored["decision"],
                "score": scored["score"],
                "reasons": scored["reasons"],
                "model_version": self.model_version,
                "latency_ms": {"db_round_trip_ms": round(db_ms, 2),
                               "scoring_ms": round(scoring_ms, 2),
                               "write_ms": round(write_ms, 2),
                               "total_ms": round(total_ms, 2)},
                "replayed": False,
                "tap_count": int(row["tap_count"]),
            }
        except (psycopg.Error, psycopg_pool.PoolTimeout):
            # Timeout or DB error: stand-in decision. The whole call was one transaction,
            # so the tap was rolled back with it.
            total_ms = (time.perf_counter() - total_start) * 1000
            return {
                "decision": "approve" if amount < 50 else "step_up",
                "score": None,
                "reasons": ["fallback_stand_in"],
                "model_version": "stand_in",
                "latency_ms": {"db_round_trip_ms": None, "scoring_ms": None,
                               "write_ms": None, "total_ms": round(total_ms, 2)},
                "replayed": False,
                "tap_count": None,
            }


# ---------------------------------------------------------------------------
# Publishing to the stream (the switch's role after it has answered)
# ---------------------------------------------------------------------------

LANDING_DIR = "/Volumes/bricksterbank_lakehouse/landing/auth_events"
VALUE_FIELDS = ("txn_id", "card_token", "merchant_id", "amount", "currency",
                "entry_mode", "merchant_country", "event_ts", "auth_decision")


def switch_outcome(decision):
    """What the switch reports on the stream: an unverified step-up does not complete."""
    return "approved" if decision == "approve" else "declined"


def publish_events(spark, dbutils, events, first_offset=9_000_000_001):
    """Write events as ONE landing file with exactly the generator's Kafka envelope.

    events: list of dicts with the request fields plus 'auth_decision'
    ('approved' / 'declined'). No extra fields, or 02 / 03 would put them in
    _rescued_data and quarantine the row.
    """
    from datetime import timedelta
    from pyspark.sql import functions as F

    payload = []
    for index, event in enumerate(events):
        value = {field: event[field] for field in VALUE_FIELDS}
        payload.append({
            "key": event["card_token"],
            "topic": "auth_events",
            "partition": abs(hash(event["card_token"])) % 6,
            "offset": first_offset + index,
            "kafka_ts": event["event_ts"] + timedelta(seconds=1),
            "value": value,
        })
    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S.%fZ")
    final_path = f"{LANDING_DIR}/live_{stamp}.json"
    tmp_dir = f"{LANDING_DIR}/_tmp_live_{stamp}"
    lines = spark.createDataFrame(payload).select(
        F.to_json(F.struct("key", "topic", "partition", "offset", "kafka_ts", "value")).alias("line"))
    lines.coalesce(1).write.mode("overwrite").text(tmp_dir)
    part = [p.path for p in dbutils.fs.ls(tmp_dir) if p.name.startswith("part-")][0]
    dbutils.fs.mv(part, final_path)
    dbutils.fs.rm(tmp_dir, True)
    return final_path, len(payload)


def reset_live(pool, spark, dbutils, card_tokens, txn_prefix="txn-live-"):
    """Remove every trace of a live run: Lakebase rows, Delta rows and live_ landing files."""
    like = f"{txn_prefix}%"
    with pool.connection() as conn:
        conn.execute("DELETE FROM auth_decisions WHERE txn_id LIKE %s", (like,))
        for card_token in card_tokens:
            conn.execute("DELETE FROM card_counters WHERE card_token = %s", (card_token,))
    for table in ("bricksterbank_lakehouse.fraud.card_events",
                  "bricksterbank_lakehouse.fraud.transaction_scores",
                  "bricksterbank_lakehouse.fraud.review_flags"):
        spark.sql(f"DELETE FROM {table} WHERE txn_id LIKE '{like}'")
    # If 02_medallion_job ran in between, live events also reached the record: remove them
    # there too, so the medallion's exact reconciliation stays intact.
    for table, column in (("bricksterbank_lakehouse.bronze.auth_events", "value.txn_id"),
                          ("bricksterbank_lakehouse.silver.transactions", "txn_id"),
                          ("bricksterbank_lakehouse.silver.transactions_quarantine", "txn_id")):
        if spark.catalog.tableExists(table):
            spark.sql(f"DELETE FROM {table} WHERE {column} LIKE '{like}'")
    removed = 0
    for file_info in dbutils.fs.ls(LANDING_DIR):
        if file_info.name.startswith("live_") and file_info.name.endswith(".json"):
            dbutils.fs.rm(file_info.path)
            removed += 1
    return removed


# ---------------------------------------------------------------------------
# Feature snapshot: lets a rehearsal start from the same card state every time
# ---------------------------------------------------------------------------

SNAPSHOT_TABLE = "bricksterbank_lakehouse.ops.demo_feature_snapshot"
FEATURE_COLUMNS = ("card_token", "txn_count_10m", "spend_10m", "txn_count_1h", "spend_1h",
                   "spend_24h", "countries_1h", "merchants_1h", "last_event_ts", "last_country",
                   "card_risk_score", "features_updated_at")


def snapshot_features(pool, spark, card_tokens):
    """Save the demo cards' card_features rows once (first run only), as the clean baseline."""
    import json
    spark.sql(f"CREATE TABLE IF NOT EXISTS {SNAPSHOT_TABLE} (card_token STRING, row_json STRING)")
    have = {r["card_token"] for r in spark.table(SNAPSHOT_TABLE).select("card_token").collect()}
    missing = [c for c in card_tokens if c not in have]
    if not missing:
        return 0
    with pool.connection() as conn:
        with conn.cursor(row_factory=dict_row) as cur:
            cur.execute(f"SELECT {', '.join(FEATURE_COLUMNS)} FROM card_features "
                        "WHERE card_token = ANY(%s)", (missing,))
            rows = cur.fetchall()
    data = [(r["card_token"], json.dumps({k: (v.isoformat() if isinstance(v, datetime) else v)
                                          for k, v in r.items()})) for r in rows]
    if data:
        spark.createDataFrame(data, "card_token string, row_json string") \
             .write.mode("append").saveAsTable(SNAPSHOT_TABLE)
    return len(data)


def restore_features(pool, spark, card_tokens):
    """Put the demo cards' card_features back to the saved baseline."""
    import json
    rows = [json.loads(r["row_json"]) for r in
            spark.table(SNAPSHOT_TABLE).where(
                spark.table(SNAPSHOT_TABLE).card_token.isin(list(card_tokens))).collect()]
    if not rows:
        return 0
    cols = list(FEATURE_COLUMNS)
    updates = ", ".join(f"{c} = EXCLUDED.{c}" for c in cols if c != "card_token")
    sql = (f"INSERT INTO card_features ({', '.join(cols)}) "
           f"VALUES ({', '.join(['%s'] * len(cols))}) "
           f"ON CONFLICT (card_token) DO UPDATE SET {updates}")
    with pool.connection() as conn:
        with conn.cursor() as cur:
            cur.executemany(sql, [tuple(r[c] for c in cols) for r in rows])
    return len(rows)
