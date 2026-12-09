"""Data measures (profiling) and data-preparation operations, all computed with Spark."""
from pyspark.sql import functions as F, types as T

from spark_jobs.common import NUMERIC_TYPES, TEMPORAL_TYPES, plain
from spark_jobs.naming import normalize_name

ATOMIC_TYPES = NUMERIC_TYPES + TEMPORAL_TYPES + (T.StringType, T.BooleanType)


# ---------------------------------------------------------------- measures

def profile(df, size_bytes=None, with_duplicates=True):
    """Compute the dataset measures in as few passes as possible.

    Measures: number of rows, number of columns, column data types, missing values
    (count and %), approximate distinct values, min / max / mean / standard deviation /
    median for numeric columns, min / max for date-time columns, duplicate rows and
    dataset size in bytes.
    """
    schema = {f.name: f.dataType for f in df.schema.fields}
    cols = df.columns
    numeric = [c for c in cols if isinstance(schema[c], NUMERIC_TYPES)]
    floating = {c for c in numeric if isinstance(schema[c], (T.FloatType, T.DoubleType))}
    temporal = [c for c in cols if isinstance(schema[c], TEMPORAL_TYPES)]

    aggs = [F.count(F.lit(1)).alias("__rows")]
    for i, c in enumerate(cols):
        missing = F.col(c).isNull()
        if c in floating:
            missing = missing | F.isnan(F.col(c))
        aggs.append(F.sum(F.when(missing, 1).otherwise(0)).alias(f"n{i}"))
        if isinstance(schema[c], ATOMIC_TYPES):
            aggs.append(F.approx_count_distinct(F.col(c), 0.05).alias(f"d{i}"))
        if c in numeric:
            aggs += [F.min(c).alias(f"mn{i}"), F.max(c).alias(f"mx{i}"),
                     F.avg(c).alias(f"av{i}"), F.stddev(c).alias(f"sd{i}")]
        elif c in temporal:
            aggs += [F.min(c).cast("string").alias(f"mn{i}"), F.max(c).cast("string").alias(f"mx{i}")]
    row = df.agg(*aggs).collect()[0].asDict()
    rows = int(row["__rows"] or 0)

    medians = {}
    if numeric and rows > 0:
        # NaN values would turn a quantile into NaN, so they are ignored here.
        clean = df.select(*[F.when(~F.isnan(F.col(c)), F.col(c)).alias(c) if c in floating else F.col(c)
                            for c in numeric])
        quantiles = clean.approxQuantile(numeric, [0.5], 0.01)
        medians = {c: (q[0] if q else None) for c, q in zip(numeric, quantiles)}

    duplicates = None
    if with_duplicates and rows > 0:
        duplicates = rows - df.dropDuplicates().count()

    columns = []
    for i, c in enumerate(cols):
        missing_count = int(row.get(f"n{i}") or 0)
        info = {
            "column": c,
            "type": schema[c].simpleString(),
            "missing": missing_count,
            "missing_pct": round(100.0 * missing_count / rows, 3) if rows else 0.0,
            "distinct_approx": row.get(f"d{i}"),
        }
        if c in numeric:
            info.update({"min": plain(row.get(f"mn{i}")), "max": plain(row.get(f"mx{i}")),
                         "mean": plain(row.get(f"av{i}")), "stddev": plain(row.get(f"sd{i}")),
                         "median": plain(medians.get(c))})
        elif c in temporal:
            info.update({"min": row.get(f"mn{i}"), "max": row.get(f"mx{i}")})
        columns.append(info)

    return {
        "rows": rows,
        "columns": len(cols),
        "size_bytes": size_bytes,
        "duplicate_rows": duplicates,
        "numeric_columns": len(numeric),
        "column_types": {c: schema[c].simpleString() for c in cols},
        "column_profiles": columns,
    }


PROFILE_CSV_HEADER = ["column", "type", "missing", "missing_pct", "distinct_approx",
                      "min", "max", "mean", "stddev", "median"]


def profile_rows(measures):
    return [[p.get(h) for h in PROFILE_CSV_HEADER] for p in measures["column_profiles"]]


# ---------------------------------------------------------------- NYC taxi preset

PAYMENT_LABELS = {1: "credit_card", 2: "cash", 3: "no_charge", 4: "dispute", 5: "unknown", 6: "voided"}


def _first_existing(df, names):
    for name in names:
        if name in df.columns:
            return name
    return None


def add_taxi_features(df, spark=None, zones_path=None):
    """Derive trip features used by the analytics tasks (duration, hour, day type, bands...)."""
    notes = []
    pick = _first_existing(df, ["tpep_pickup_datetime", "lpep_pickup_datetime", "pickup_datetime"])
    drop = _first_existing(df, ["tpep_dropoff_datetime", "lpep_dropoff_datetime", "dropoff_datetime"])
    if not pick or not drop:
        return df, ["taxi features skipped: no pickup/dropoff time columns"]

    p = F.col(pick).cast("timestamp")
    d = F.col(drop).cast("timestamp")
    df = (df.withColumn("pickup_ts", p)
            .withColumn("trip_duration_min", F.round((d.cast("long") - p.cast("long")) / 60.0, 2))
            .withColumn("pickup_hour", F.hour(p))
            .withColumn("pickup_dow", F.dayofweek(p))
            .withColumn("pickup_date", F.to_date(p)))
    df = df.withColumn("day_type", F.when(F.col("pickup_dow").isin(1, 7), "weekend").otherwise("weekday"))
    hour = F.col("pickup_hour")
    df = df.withColumn("pickup_period",
                       F.when(hour < 6, "night").when(hour < 12, "morning")
                        .when(hour < 17, "afternoon").when(hour < 21, "evening").otherwise("night"))
    notes.append("derived pickup_ts, trip_duration_min, pickup_hour, pickup_dow, pickup_date, day_type, pickup_period")

    if "payment_type" in df.columns:
        mapping = F.create_map(*[x for k, v in PAYMENT_LABELS.items() for x in (F.lit(k), F.lit(v))])
        df = df.withColumn("payment_label",
                           F.coalesce(mapping[F.col("payment_type").cast("int")], F.lit("other")))
        notes.append("derived payment_label")
    if "trip_distance" in df.columns:
        dist = F.col("trip_distance")
        df = df.withColumn("distance_band",
                           F.when(dist < 2, "short_lt_2mi").when(dist < 8, "medium_2_8mi").otherwise("long_gt_8mi"))
        notes.append("derived distance_band")
    if "tip_amount" in df.columns and "fare_amount" in df.columns:
        df = df.withColumn("tip_pct", F.when(F.col("fare_amount") > 0,
                                              F.round(100.0 * F.col("tip_amount") / F.col("fare_amount"), 2)))
        df = df.withColumn("tip_level",
                           F.when(F.col("tip_amount") <= 0, "no_tip")
                            .when(F.col("tip_pct") < 15, "tip_lt_15pct").otherwise("tip_15pct_plus"))
        notes.append("derived tip_pct, tip_level")

    if zones_path and spark is not None and {"pulocationid", "dolocationid"} <= set(df.columns):
        try:
            from spark_jobs.common import to_spark_path, normalize_columns
            zones = normalize_columns(spark.read.option("header", True).option("inferSchema", True)
                                      .csv(to_spark_path(zones_path)))
            zones = zones.select(F.col("locationid").cast("int").alias("zone_id"),
                                 F.col("borough").cast("string").alias("borough"))
            pu = zones.withColumnRenamed("zone_id", "pulocationid").withColumnRenamed("borough", "pu_borough")
            do = zones.withColumnRenamed("zone_id", "dolocationid").withColumnRenamed("borough", "do_borough")
            df = (df.withColumn("pulocationid", F.col("pulocationid").cast("int"))
                    .withColumn("dolocationid", F.col("dolocationid").cast("int"))
                    .join(F.broadcast(pu), "pulocationid", "left")
                    .join(F.broadcast(do), "dolocationid", "left"))
            notes.append("joined taxi zone lookup for pu_borough, do_borough")
        except Exception as exc:
            notes.append(f"zone lookup skipped: {exc}")
    return df, notes


def taxi_clean_filters(df, date_from=None, date_to=None):
    """Rules that remove clearly invalid taxi trips."""
    rules = []
    if "trip_distance" in df.columns:
        rules.append(("trip_distance between 0 and 100 miles (exclusive of 0)",
                      (F.col("trip_distance") > 0) & (F.col("trip_distance") < 100)))
    if "fare_amount" in df.columns:
        rules.append(("fare_amount between 0 and 500 (exclusive of 0)",
                      (F.col("fare_amount") > 0) & (F.col("fare_amount") < 500)))
    if "trip_duration_min" in df.columns:
        rules.append(("trip duration between 1 and 180 minutes",
                      F.col("trip_duration_min").between(1, 180)))
    if "passenger_count" in df.columns:
        rules.append(("passenger_count between 1 and 6 (or not recorded)",
                      F.col("passenger_count").isNull() | F.col("passenger_count").between(1, 6)))
    if "pickup_date" in df.columns and date_from and date_to:
        rules.append((f"pickup date from {date_from} to before {date_to}",
                      (F.col("pickup_date") >= F.lit(date_from).cast("date"))
                      & (F.col("pickup_date") < F.lit(date_to).cast("date"))))
    return rules


# ---------------------------------------------------------------- generic operations

OPERATORS = (">", ">=", "<", "<=", "==", "!=", "between", "in", "contains", "is_null", "not_null")


def build_condition(df, rule):
    col_name = normalize_name(rule.get("column", ""))
    if col_name not in df.columns:
        raise ValueError(f"filter column not found: {rule.get('column')}")
    col = F.col(col_name)
    op = rule.get("op", "==")
    value = rule.get("value")

    def lit(v):
        if isinstance(v, str):
            text = v.strip()
            try:
                return F.lit(float(text)) if any(ch in text for ch in ".eE") else F.lit(int(text))
            except ValueError:
                return F.lit(text)
        return F.lit(v)

    if op == ">":
        return col > lit(value)
    if op == ">=":
        return col >= lit(value)
    if op == "<":
        return col < lit(value)
    if op == "<=":
        return col <= lit(value)
    if op == "==":
        return col == lit(value)
    if op == "!=":
        return col != lit(value)
    if op == "between":
        low, high = [v.strip() for v in str(value).split(",", 1)]
        return col.between(lit(low), lit(high))
    if op == "in":
        values = [v.strip() for v in str(value).split(",") if v.strip()]
        return col.cast("string").isin(values)
    if op == "contains":
        return col.cast("string").contains(str(value))
    if op == "is_null":
        return col.isNull()
    if op == "not_null":
        return col.isNotNull()
    raise ValueError(f"unknown operator: {op}")


def handle_missing(df, missing):
    strategy = (missing or {}).get("strategy", "none")
    cols = [normalize_name(c) for c in (missing or {}).get("columns") or [] if normalize_name(c) in df.columns]
    schema = {f.name: f.dataType for f in df.schema.fields}
    if strategy == "none":
        return df, None
    if strategy == "drop_rows":
        return df.na.drop(subset=cols or None), f"dropped rows with missing values in {cols or 'any column'}"
    if strategy in ("fill_mean", "fill_median"):
        numeric = [c for c in (cols or df.columns) if isinstance(schema[c], NUMERIC_TYPES)]
        text = [c for c in (cols or df.columns) if isinstance(schema[c], T.StringType)]
        fills = {}
        if numeric:
            if strategy == "fill_mean":
                row = df.agg(*[F.avg(c).alias(c) for c in numeric]).collect()[0].asDict()
                fills = {c: row[c] for c in numeric if row[c] is not None}
            else:
                quantiles = df.approxQuantile(numeric, [0.5], 0.01)
                fills = {c: q[0] for c, q in zip(numeric, quantiles) if q}
            # integer columns need integer fill values
            for c in list(fills):
                if not isinstance(schema[c], (T.FloatType, T.DoubleType, T.DecimalType)):
                    fills[c] = int(round(fills[c]))
        for c in text:
            fills[c] = "unknown"
        if fills:
            df = df.na.fill(fills)
        label = "mean" if strategy == "fill_mean" else "median"
        return df, f"filled missing numeric values with the {label} and text values with 'unknown' ({len(fills)} columns)"
    if strategy == "fill_value":
        value = (missing or {}).get("value", "0")
        try:
            number = float(value)
            numeric = [c for c in (cols or df.columns) if isinstance(schema[c], NUMERIC_TYPES)]
            df = df.na.fill(number, subset=numeric or None)
        except ValueError:
            text = [c for c in (cols or df.columns) if isinstance(schema[c], T.StringType)]
            df = df.na.fill(str(value), subset=text or None)
        return df, f"filled missing values with {value}"
    raise ValueError(f"unknown missing-value strategy: {strategy}")


def apply_prep(df, prep, spark=None):
    """Apply the selected operations in a fixed order and return (df, list_of_applied_steps)."""
    prep = prep or {}
    applied = []

    renames = {normalize_name(k): normalize_name(v) for k, v in (prep.get("rename") or {}).items() if v}
    for old, new in renames.items():
        if old in df.columns and new and new != old:
            df = df.withColumnRenamed(old, new)
            applied.append(f"renamed column {old} -> {new}")

    if prep.get("taxi_features"):
        df, notes = add_taxi_features(df, spark, prep.get("zones_path"))
        applied += notes

    df, note = handle_missing(df, prep.get("missing"))
    if note:
        applied.append(note)

    if prep.get("taxi_clean"):
        for label, condition in taxi_clean_filters(df, prep.get("date_from"), prep.get("date_to")):
            df = df.filter(condition)
            applied.append(f"filter: {label}")

    for rule in prep.get("filters") or []:
        if not rule.get("column"):
            continue
        df = df.filter(build_condition(df, rule))
        applied.append(f"filter: {rule.get('column')} {rule.get('op')} {rule.get('value', '')}".strip())

    if prep.get("drop_duplicates"):
        subset = [normalize_name(c) for c in prep.get("duplicate_columns") or [] if normalize_name(c) in df.columns]
        df = df.dropDuplicates(subset or None)
        applied.append(f"removed duplicate rows{' on ' + ', '.join(subset) if subset else ''}")

    fraction = float(prep.get("sample_fraction") or 1.0)
    if 0 < fraction < 1:
        df = df.sample(withReplacement=False, fraction=fraction, seed=42)
        applied.append(f"random sample of {fraction:.0%} of the rows (seed 42)")
    return df, applied
