"""Column-name rules and dataset presets.

This module has no Spark import, so the web app can use it too.
"""
import re

# Columns the NYC taxi preset adds during data preparation, with a simple kind for the UI.
TAXI_DERIVED_COLUMNS = {
    "pickup_ts": "datetime",
    "trip_duration_min": "numeric",
    "pickup_hour": "numeric",
    "pickup_dow": "numeric",
    "pickup_date": "datetime",
    "day_type": "text",
    "pickup_period": "text",
    "payment_label": "text",
    "distance_band": "text",
    "tip_pct": "numeric",
    "tip_level": "text",
    "pu_borough": "text",
    "do_borough": "text",
}

# Default task settings when the NYC taxi preset is on.
TAXI_TASK_DEFAULTS = {
    "supervised": {
        "target": "fare_amount",
        "features": ["trip_distance", "trip_duration_min", "pickup_hour", "pickup_dow",
                     "passenger_count", "pulocationid", "dolocationid", "ratecodeid"],
        "model": "rf",
    },
    "kmeans": {
        "features": ["trip_distance", "trip_duration_min", "fare_amount", "tip_amount", "pickup_hour"],
        "k": 6,
    },
    "time_aggregation": {
        "time_column": "tpep_pickup_datetime",
        "value_columns": ["fare_amount", "trip_distance", "tip_amount"],
    },
    "fpgrowth": {
        "columns": ["pickup_period", "day_type", "payment_label", "distance_band",
                    "tip_level", "pu_borough", "do_borough"],
        "bucket_columns": [],
    },
    "correlation": {
        "columns": ["trip_distance", "trip_duration_min", "fare_amount", "tip_amount",
                    "total_amount", "passenger_count"],
    },
}

TASK_TITLES = {
    "supervised": "Supervised learning (regression / classification)",
    "kmeans": "Unsupervised learning (K-Means clustering)",
    "time_aggregation": "Time-based aggregation",
    "fpgrowth": "Association rules (FP-Growth)",
    "correlation": "Feature analysis (correlation)",
}


def normalize_name(name):
    """Lower-case, replace anything that is not a letter, digit or underscore."""
    cleaned = re.sub(r"[^0-9a-zA-Z_]+", "_", str(name).strip()).strip("_").lower()
    if not cleaned:
        cleaned = "col"
    if cleaned[0].isdigit():
        cleaned = "c_" + cleaned
    return cleaned


def normalize_names(names):
    """Normalize a list of names and keep them unique (a, a_2, a_3 ...)."""
    seen = set()
    out = []
    for name in names:
        base = normalize_name(name)
        candidate = base
        i = 1
        while candidate in seen:
            i += 1
            candidate = f"{base}_{i}"
        seen.add(candidate)
        out.append(candidate)
    return out
