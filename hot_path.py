"""Synchronous authorisation hot path for BricksterBank (used by 05_demo and 06_tests_and_metrics).

One implementation of authorise(), so the demo and the tests call the same code:

* one Lakebase round trip: authorise_lookup() returns a stored decision for a retried txn_id,
  or registers the tap (register_tap) and reads profile + stream features
* score with the @champion rules model, loaded once
* one insert into auth_decisions (ON CONFLICT DO NOTHING keeps a concurrent winner)
* any DB error, statement timeout (100 ms) or pool wait over 100 ms -> stand-in decision

The Lakebase tables and the register_tap / authorise_lookup functions are created by
01_setup; this module only uses them.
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
        # unknown_card from firing (None must stay None).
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
                    "txn_count_10m": (row["txn_count_10m"] or 0) + 1,   # + this swipe; the stream hasn't seen it yet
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


def switch_outcome(decision):
    """What the switch reports on the stream: an unverified step-up does not complete."""
    return "approved" if decision == "approve" else "declined"
