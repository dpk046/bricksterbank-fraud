"""Pure-Python rules for BricksterBank card transaction scoring."""

from datetime import date, datetime, timezone
import math

COUNTRY_CENTROIDS = {
    "NL": (52.1326, 5.2913),
    "DE": (51.1657, 10.4515),
    "BE": (50.5011, 4.4764),
    "GB": (54.2736, -2.4494),
    "UK": (54.2736, -2.4494),
    "US": (39.8283, -98.5795),
}

FEATURE_KEYS = (
    "amount", "entry_mode", "merchant_country", "event_ts",
    "home_country", "card_status", "avg_spend_30d", "risk_tier",
    "txn_count_10m", "countries_1h", "burst_count_60s",
    "last_country", "last_tap_ts", "features_updated_at",
)


def _number(value):
    if value is None:
        return 0.0
    try:
        return float(value)
    except (TypeError, ValueError):
        return 0.0


def _text(value):
    if value is None:
        return None
    text = str(value).strip()
    return text or None


def _utc(value):
    if value.tzinfo is None:
        return value.replace(tzinfo=timezone.utc)
    return value.astimezone(timezone.utc)


def _timestamp(value):
    if value is None:
        return None
    if isinstance(value, datetime):
        return _utc(value)
    if isinstance(value, date):
        return _utc(datetime.combine(value, datetime.min.time()))
    if hasattr(value, "to_pydatetime"):
        return _utc(value.to_pydatetime())
    if isinstance(value, (int, float)):
        return datetime.fromtimestamp(value, timezone.utc)
    text = _text(value)
    if text is None:
        return None
    if text.endswith(("Z", "z")):
        text = text[:-1] + "+00:00"
    try:
        return _utc(datetime.fromisoformat(text))
    except ValueError:
        return None


def _distance_km(first, second):
    lat1, lon1 = COUNTRY_CENTROIDS[first]
    lat2, lon2 = COUNTRY_CENTROIDS[second]
    phi1, phi2 = math.radians(lat1), math.radians(lat2)
    dphi = math.radians(lat2 - lat1)
    dlambda = math.radians(lon2 - lon1)
    a = (math.sin(dphi / 2) ** 2
         + math.cos(phi1) * math.cos(phi2) * math.sin(dlambda / 2) ** 2)
    return 6371.0 * 2 * math.asin(min(1.0, math.sqrt(a)))


def score_one(features: dict) -> dict:
    """Score one feature dictionary and return decision, score, and reasons."""
    source = dict(features or {})
    values = {key: source.get(key) for key in FEATURE_KEYS}
    reasons = []
    score = 0.0
    hard_decline = False

    def add_points(points, reason):
        nonlocal score
        if points:
            score += points
            reasons.append(reason)

    def decline(reason):
        nonlocal hard_decline
        hard_decline = True
        reasons.append(reason)

    has_input = any(
        value is not None and not (isinstance(value, str) and not value.strip())
        for value in values.values()
    )
    profile_fields = ("card_status", "home_country", "avg_spend_30d", "risk_tier")
    has_profile = any(values[field] is not None for field in profile_fields)
    card_status = _text(values["card_status"])

    if has_input and not has_profile:
        decline("unknown_card")
    elif card_status is not None and card_status.casefold() != "active":
        decline("inactive_card")

    if not has_input:
        reasons.append("no_features")

    updated_at = _timestamp(values["features_updated_at"])
    if updated_at is not None:
        age_seconds = (datetime.now(timezone.utc) - updated_at).total_seconds()
        if age_seconds > 300:
            reasons.append("stale_features")

    velocity = max(_number(values["burst_count_60s"]),
                   _number(values["txn_count_10m"]))
    if velocity >= 5:
        add_points(40, "velocity_at_least_5")
    elif velocity >= 3:
        add_points(20, "velocity_at_least_3")

    if _number(values["countries_1h"]) >= 3:
        add_points(30, "multiple_countries_1h")

    merchant_country = _text(values["merchant_country"])
    previous_country = _text(values["last_country"])
    event_ts = _timestamp(values["event_ts"])
    last_tap_ts = _timestamp(values["last_tap_ts"])
    if (merchant_country in COUNTRY_CENTROIDS
            and previous_country in COUNTRY_CENTROIDS
            and merchant_country != previous_country
            and event_ts is not None and last_tap_ts is not None):
        elapsed_seconds = (event_ts - last_tap_ts).total_seconds()
        if elapsed_seconds > 0:
            speed_kmh = _distance_km(merchant_country, previous_country) * 3600 / elapsed_seconds
            if speed_kmh > 900:
                add_points(40, "impossible_travel")
                decline("impossible_travel_hard_decline")

    average_spend = _number(values["avg_spend_30d"])
    if average_spend > 0:
        ratio = _number(values["amount"]) / average_spend
        if ratio > 10:
            add_points(35, "amount_over_10x_average")
        elif ratio > 5:
            add_points(25, "amount_over_5x_average")

    entry_mode = (_text(values["entry_mode"]) or "").casefold()
    if entry_mode in ("magstripe", "manual"):
        add_points(15, "risky_entry_mode")

    home_country = _text(values["home_country"])
    if (merchant_country is not None and home_country is not None
            and merchant_country != home_country):
        add_points(10, "cross_border")

    if (_text(values["risk_tier"]) or "").casefold() == "high":
        add_points(10, "high_risk_tier")

    score = min(100.0, max(0.0, score))
    if hard_decline:
        decision = "decline"
    elif score >= 70:
        decision = "decline"
    elif score >= 40:
        decision = "step_up"
    else:
        decision = "approve"

    return {"decision": decision, "score": float(score), "reasons": reasons}