"""The analytics and machine-learning tasks (Spark SQL + Spark MLlib).

Every task returns a dict with: status (completed / skipped / failed), reason, metrics,
files (paths of saved outputs) and seconds. Outputs go under <job output>/<task name>/.
"""
import time

from pyspark.ml import Pipeline
from pyspark.ml.classification import LogisticRegression, RandomForestClassifier
from pyspark.ml.clustering import KMeans
from pyspark.ml.evaluation import (ClusteringEvaluator, MulticlassClassificationEvaluator,
                                   RegressionEvaluator)
from pyspark.ml.feature import StandardScaler, StringIndexer, VectorAssembler
from pyspark.ml.fpm import FPGrowth
from pyspark.ml.regression import GBTRegressor, LinearRegression, RandomForestRegressor
from pyspark.ml.stat import Correlation
from pyspark.sql import functions as F, types as T

from spark_jobs.common import NUMERIC_TYPES, TEMPORAL_TYPES, plain
from spark_jobs.naming import TASK_TITLES, normalize_name

MAX_CATEGORIES = 64


def _existing(df, names):
    wanted = [normalize_name(n) for n in (names or [])]
    return [n for n in dict.fromkeys(wanted) if n in df.columns]


def _numeric(df, names):
    return [n for n in names if isinstance(df.schema[n].dataType, NUMERIC_TYPES)]


def _text(df, names):
    return [n for n in names if isinstance(df.schema[n].dataType, (T.StringType, T.BooleanType))]


def _result(name, status, reason=None, **extra):
    out = {"task": name, "title": TASK_TITLES.get(name, name), "status": status}
    if reason:
        out["reason"] = reason
    out.update(extra)
    return out


# ---------------------------------------------------------------- 1. supervised learning

def run_supervised(df, cfg, store, prefix="supervised/"):
    name = "supervised"
    target = normalize_name(cfg.get("target") or "")
    if not target or target not in df.columns:
        return _result(name, "skipped", "No target column was selected, so a supervised model cannot be trained.")
    features = [c for c in _existing(df, cfg.get("features")) if c != target]
    numeric_feats = _numeric(df, features)
    text_feats = _text(df, features)
    notes = []

    # Text features with too many categories make tree models slow; keep the manageable ones.
    if text_feats:
        counts = df.agg(*[F.approx_count_distinct(c).alias(c) for c in text_feats]).collect()[0].asDict()
        kept = [c for c in text_feats if (counts[c] or 0) <= MAX_CATEGORIES]
        dropped = sorted(set(text_feats) - set(kept))
        if dropped:
            notes.append(f"text features with more than {MAX_CATEGORIES} categories were left out: {', '.join(dropped)}")
        text_feats = kept
    if not numeric_feats and not text_feats:
        return _result(name, "skipped", "No usable feature columns were selected.")

    target_numeric = isinstance(df.schema[target].dataType, NUMERIC_TYPES)
    mode = cfg.get("mode", "auto")
    if mode == "auto":
        if target_numeric:
            distinct = df.select(F.approx_count_distinct(target)).first()[0] or 0
            mode = "regression" if distinct > 20 else "classification"
        else:
            mode = "classification"

    data = df.select(*(numeric_feats + text_feats + [target])).na.drop(subset=[target])
    fraction = float(cfg.get("sample_fraction") or 1.0)
    if 0 < fraction < 1:
        data = data.sample(False, fraction, seed=7)

    stages, indexed = [], []
    for c in text_feats:
        stages.append(StringIndexer(inputCol=c, outputCol=f"{c}__idx", handleInvalid="keep"))
        indexed.append(f"{c}__idx")
    assembled = numeric_feats + indexed
    stages.append(VectorAssembler(inputCols=assembled, outputCol="features", handleInvalid="skip"))

    model_type = cfg.get("model", "rf")
    num_trees = int(cfg.get("num_trees", 20))
    max_depth = int(cfg.get("max_depth", 6))
    max_bins = max(32, MAX_CATEGORIES + 2)
    if mode == "classification":
        stages.append(StringIndexer(inputCol=target, outputCol="label", handleInvalid="skip"))
        if model_type == "linear":
            estimator = LogisticRegression(featuresCol="features", labelCol="label", maxIter=int(cfg.get("max_iter", 50)))
            model_type = "logistic"
        else:
            estimator = RandomForestClassifier(featuresCol="features", labelCol="label", numTrees=num_trees,
                                               maxDepth=max_depth, maxBins=max_bins, seed=42)
            model_type = "rf"
    else:
        data = data.withColumn("label", F.col(target).cast("double"))
        if model_type == "linear":
            estimator = LinearRegression(featuresCol="features", labelCol="label",
                                         maxIter=int(cfg.get("max_iter", 50)), regParam=float(cfg.get("reg_param", 0.0)))
        elif model_type == "gbt":
            estimator = GBTRegressor(featuresCol="features", labelCol="label", maxIter=int(cfg.get("max_iter", 20)),
                                     maxDepth=max_depth, maxBins=max_bins, seed=42)
        else:
            estimator = RandomForestRegressor(featuresCol="features", labelCol="label", numTrees=num_trees,
                                              maxDepth=max_depth, maxBins=max_bins, seed=42)
            model_type = "rf"
    stages.append(estimator)

    ratio = float(cfg.get("train_ratio", 0.8))
    train, test = data.randomSplit([ratio, 1 - ratio], seed=42)
    start = time.time()
    fitted = Pipeline(stages=stages).fit(train)
    fit_seconds = round(time.time() - start, 3)
    predictions = fitted.transform(test).cache()

    if mode == "regression":
        metrics = {m: plain(RegressionEvaluator(labelCol="label", predictionCol="prediction", metricName=m)
                            .evaluate(predictions)) for m in ("rmse", "mae", "r2")}
    else:
        metrics = {m: plain(MulticlassClassificationEvaluator(labelCol="label", predictionCol="prediction",
                                                              metricName=m).evaluate(predictions))
                   for m in ("accuracy", "f1", "weightedPrecision", "weightedRecall")}
    test_rows = predictions.count()
    metrics.update({"test_rows": test_rows, "fit_seconds": fit_seconds})

    model = fitted.stages[-1]
    importance_rows = []
    try:
        if model_type in ("rf", "gbt"):
            values = model.featureImportances.toArray()
            importance_rows = sorted(([c.replace("__idx", ""), float(v)] for c, v in zip(assembled, values)),
                                     key=lambda r: -r[1])
        elif mode == "classification" and getattr(model, "numClasses", 2) > 2:
            # multinomial logistic regression: mean absolute coefficient per feature
            values = abs(model.coefficientMatrix.toArray()).mean(axis=0)
            importance_rows = sorted(([c.replace("__idx", ""), float(v)] for c, v in zip(assembled, values)),
                                     key=lambda r: -r[1])
        else:
            values = model.coefficients.toArray()
            importance_rows = sorted(([c.replace("__idx", ""), float(v)] for c, v in zip(assembled, values)),
                                     key=lambda r: -abs(r[1]))
    except Exception as exc:
        notes.append(f"feature importance not available: {str(exc)[:200]}")

    files = [
        store.write_json(prefix + "metrics.json", {"mode": mode, "model": model_type, "target": target,
                                                   "features": numeric_feats + text_feats, "metrics": metrics,
                                                   "notes": notes}),
        store.write_rows_csv(prefix + "feature_importance.csv", ["feature", "importance"], importance_rows),
        store.write_df_csv(prefix + "predictions_sample.csv",
                           predictions.select(F.col(target).alias("actual"), F.col("prediction"),
                                              *[F.col(c) for c in (numeric_feats + text_feats)[:6]]), limit=300),
    ]
    predictions.unpersist()
    return _result(name, "completed", mode=mode, model=model_type, target=target,
                   features=numeric_feats + text_feats, metrics=metrics, notes=notes,
                   files=[f for f in files if f])


# ---------------------------------------------------------------- 2. K-Means clustering

def run_kmeans(df, cfg, store, prefix="kmeans/"):
    name = "kmeans"
    features = _numeric(df, _existing(df, cfg.get("features")))
    if len(features) < 2:
        return _result(name, "skipped", "K-Means needs at least two numeric feature columns.")
    k = int(cfg.get("k", 5))
    max_iter = int(cfg.get("max_iter", 20))
    data = df.select(*features).na.drop()
    fraction = float(cfg.get("sample_fraction") or 1.0)
    if 0 < fraction < 1:
        data = data.sample(False, fraction, seed=7)

    pipeline = Pipeline(stages=[
        VectorAssembler(inputCols=features, outputCol="raw_features", handleInvalid="skip"),
        StandardScaler(inputCol="raw_features", outputCol="features", withMean=True, withStd=True),
        KMeans(featuresCol="features", k=k, maxIter=max_iter, seed=42),
    ])
    start = time.time()
    fitted = pipeline.fit(data)
    fit_seconds = round(time.time() - start, 3)
    model = fitted.stages[-1]
    predicted = fitted.transform(data).cache()

    profile_df = (predicted.groupBy("prediction")
                  .agg(F.count(F.lit(1)).alias("size"), *[F.round(F.avg(c), 3).alias(f"avg_{c}") for c in features])
                  .orderBy("prediction").withColumnRenamed("prediction", "cluster"))
    profile_rows = profile_df.collect()
    total = sum(r["size"] for r in profile_rows) or 1

    sample_fraction = min(1.0, 100000.0 / total)
    sample = predicted.sample(False, sample_fraction, seed=11) if sample_fraction < 1 else predicted
    silhouette = ClusteringEvaluator(featuresCol="features", predictionCol="prediction").evaluate(sample)

    metrics = {
        "k": k, "rows": total, "silhouette": plain(silhouette),
        "training_cost": plain(model.summary.trainingCost) if model.hasSummary else None,
        "iterations": model.summary.numIter if model.hasSummary else None,
        "fit_seconds": fit_seconds,
    }
    centers = [[i] + [round(float(v), 4) for v in center] for i, center in enumerate(model.clusterCenters())]
    files = [
        store.write_json(prefix + "metrics.json", {"features": features, "metrics": metrics}),
        store.write_rows_csv(prefix + "cluster_profiles.csv", profile_df.columns,
                             [list(r) for r in profile_rows]),
        store.write_rows_csv(prefix + "centers_standardized.csv", ["cluster"] + features, centers),
    ]
    predicted.unpersist()
    return _result(name, "completed", features=features, metrics=metrics, files=[f for f in files if f])


# ---------------------------------------------------------------- 3. time-based aggregation

DAY_NAMES = {1: "Sunday", 2: "Monday", 3: "Tuesday", 4: "Wednesday", 5: "Thursday", 6: "Friday", 7: "Saturday"}


def _group_aggregation(df, group_col, values, store, prefix, reason):
    aggs = [F.count(F.lit(1)).alias("records")]
    for v in values:
        aggs += [F.round(F.avg(v), 3).alias(f"avg_{v}"), F.round(F.sum(v), 2).alias(f"sum_{v}")]
    table = df.groupBy(group_col).agg(*aggs).orderBy(F.desc("records"))
    path = store.write_df_csv(prefix + f"by_{group_col}.csv", table, limit=1000)
    return _result("time_aggregation", "replaced", reason, replacement=f"aggregation by {group_col}",
                   files=[p for p in [path] if p])


def run_time_aggregation(df, cfg, store, prefix="time_aggregation/"):
    name = "time_aggregation"
    time_col = normalize_name(cfg.get("time_column") or "")
    values = _numeric(df, _existing(df, cfg.get("value_columns")))
    group_col = normalize_name(cfg.get("group_column") or "")

    ts = None
    if time_col in df.columns:
        data_type = df.schema[time_col].dataType
        ts = F.col(time_col).cast("timestamp") if isinstance(data_type, TEMPORAL_TYPES) else F.to_timestamp(F.col(time_col))
    base = df.withColumn("__ts", ts).filter(F.col("__ts").isNotNull()) if ts is not None else None
    if base is None or base.limit(1).count() == 0:
        reason = "No usable date/time column, so time-based aggregation is not possible."
        if group_col in df.columns:
            return _group_aggregation(df, group_col, values, store, prefix, reason + f" Replaced with aggregation by {group_col}.")
        return _result(name, "skipped", reason)

    aggs = [F.count(F.lit(1)).alias("records")]
    for v in values:
        aggs += [F.round(F.avg(v), 3).alias(f"avg_{v}"), F.round(F.sum(v), 2).alias(f"sum_{v}")]

    by_hour = base.groupBy(F.hour("__ts").alias("hour")).agg(*aggs).orderBy("hour")
    day_name = F.create_map(*[x for k, v in DAY_NAMES.items() for x in (F.lit(k), F.lit(v))])
    by_dow = (base.groupBy(F.dayofweek("__ts").alias("day_of_week")).agg(*aggs)
              .withColumn("day_name", day_name[F.col("day_of_week")]).orderBy("day_of_week"))
    by_day = base.groupBy(F.to_date("__ts").alias("date")).agg(*aggs).orderBy("date")
    by_month = base.groupBy(F.date_format("__ts", "yyyy-MM").alias("month")).agg(*aggs).orderBy("month")
    heat = base.groupBy(F.dayofweek("__ts").alias("day_of_week"), F.hour("__ts").alias("hour")).count().orderBy("day_of_week", "hour")

    hour_rows = by_hour.collect()
    dow_rows = by_dow.collect()
    busiest_hour = max(hour_rows, key=lambda r: r["records"]) if hour_rows else None
    busiest_day = max(dow_rows, key=lambda r: r["records"]) if dow_rows else None
    metrics = {
        "time_column": time_col, "value_columns": values,
        "busiest_hour": busiest_hour["hour"] if busiest_hour else None,
        "busiest_day": busiest_day["day_name"] if busiest_day else None,
    }
    files = [
        store.write_rows_csv(prefix + "by_hour.csv", by_hour.columns, [list(r) for r in hour_rows]),
        store.write_rows_csv(prefix + "by_day_of_week.csv", by_dow.columns, [list(r) for r in dow_rows]),
        store.write_df_csv(prefix + "by_date.csv", by_day, limit=2000),
        store.write_df_csv(prefix + "by_month.csv", by_month, limit=500),
        store.write_df_csv(prefix + "weekday_hour_counts.csv", heat, limit=200),
        store.write_json(prefix + "metrics.json", metrics),
    ]
    return _result(name, "completed", metrics=metrics, files=[f for f in files if f])


# ---------------------------------------------------------------- 4. FP-Growth association rules

def run_fpgrowth(df, cfg, store, prefix="fpgrowth/"):
    name = "fpgrowth"
    item_cols = _existing(df, cfg.get("columns"))
    bucket_cols = _numeric(df, _existing(df, cfg.get("bucket_columns")))
    notes = []
    if item_cols:
        counts = df.agg(*[F.approx_count_distinct(c).alias(c) for c in item_cols]).collect()[0].asDict()
        too_many = [c for c in item_cols if (counts[c] or 0) > 50]
        if too_many:
            notes.append(f"columns with more than 50 values were left out: {', '.join(too_many)}")
        item_cols = [c for c in item_cols if c not in too_many]

    data = df
    for c in bucket_cols:
        q = data.approxQuantile(c, [0.33, 0.66], 0.01)
        if len(q) == 2:
            data = data.withColumn(f"{c}_band", F.when(F.col(c) <= q[0], "low")
                                   .when(F.col(c) <= q[1], "medium").otherwise("high"))
            item_cols.append(f"{c}_band")
    if len(item_cols) < 2:
        return _result(name, "skipped", "FP-Growth needs at least two categorical (or bucketed) columns.", notes=notes)

    items = F.array(*[F.when(F.col(c).isNotNull(), F.concat(F.lit(f"{c}="), F.col(c).cast("string")))
                      for c in item_cols])
    transactions = data.select(F.array_distinct(F.filter(items, lambda x: x.isNotNull())).alias("items"))
    transactions = transactions.filter(F.size("items") > 0)
    fraction = float(cfg.get("sample_fraction") or 1.0)
    if 0 < fraction < 1:
        transactions = transactions.sample(False, fraction, seed=7)
    transactions = transactions.cache()
    n_transactions = transactions.count()

    min_support = float(cfg.get("min_support", 0.05))
    min_confidence = float(cfg.get("min_confidence", 0.3))
    start = time.time()
    model = FPGrowth(itemsCol="items", minSupport=min_support, minConfidence=min_confidence).fit(transactions)
    itemsets = (model.freqItemsets.withColumn("support", F.round(F.col("freq") / F.lit(n_transactions), 4))
                .withColumn("size", F.size("items")).orderBy(F.desc("freq")).limit(100))
    itemsets = itemsets.select(F.array_join("items", " + ").alias("itemset"), "size", "freq", "support")
    rules = model.associationRules
    rule_cols = [F.array_join("antecedent", " + ").alias("if_items"),
                 F.array_join("consequent", " + ").alias("then_item"),
                 F.round("confidence", 4).alias("confidence"), F.round("lift", 4).alias("lift")]
    if "support" in rules.columns:
        rule_cols.append(F.round("support", 4).alias("support"))
    rules = rules.orderBy(F.desc("lift"), F.desc("confidence")).limit(100).select(*rule_cols)
    itemset_rows = itemsets.collect()
    rule_rows = rules.collect()
    fit_seconds = round(time.time() - start, 3)

    metrics = {"transactions": n_transactions, "item_columns": item_cols, "min_support": min_support,
               "min_confidence": min_confidence, "frequent_itemsets_shown": len(itemset_rows),
               "rules_shown": len(rule_rows), "fit_seconds": fit_seconds}
    files = [
        store.write_rows_csv(prefix + "frequent_itemsets.csv", itemsets.columns, [list(r) for r in itemset_rows]),
        store.write_rows_csv(prefix + "association_rules.csv", rules.columns, [list(r) for r in rule_rows]),
        store.write_json(prefix + "metrics.json", {"metrics": metrics, "notes": notes}),
    ]
    transactions.unpersist()
    return _result(name, "completed", metrics=metrics, notes=notes, files=[f for f in files if f])


# ---------------------------------------------------------------- 5. correlation (feature analysis)

def run_correlation(df, cfg, store, prefix="correlation/"):
    name = "correlation"
    cols = _numeric(df, _existing(df, cfg.get("columns")))
    if not cols:
        cols = _numeric(df, df.columns)[:12]
    if len(cols) < 2:
        return _result(name, "skipped", "Correlation needs at least two numeric columns.")
    data = df.select(*cols).na.drop()
    vectors = VectorAssembler(inputCols=cols, outputCol="v", handleInvalid="skip").transform(data).select("v")
    matrix = Correlation.corr(vectors, "v", "pearson").head()[0].toArray()
    rows = [[c] + [round(float(x), 4) for x in matrix[i]] for i, c in enumerate(cols)]
    pairs = sorted(([cols[i], cols[j], round(float(matrix[i][j]), 4)]
                    for i in range(len(cols)) for j in range(i + 1, len(cols))),
                   key=lambda r: -abs(r[2]))
    files = [
        store.write_rows_csv(prefix + "correlation_matrix.csv", ["column"] + cols, rows),
        store.write_rows_csv(prefix + "top_pairs.csv", ["column_a", "column_b", "pearson_r"], pairs),
    ]
    return _result(name, "completed", metrics={"columns": cols, "strongest_pair": pairs[0] if pairs else None},
                   files=[f for f in files if f])


TASKS = {
    "supervised": run_supervised,
    "kmeans": run_kmeans,
    "time_aggregation": run_time_aggregation,
    "fpgrowth": run_fpgrowth,
    "correlation": run_correlation,
}


def run_task(df, task_cfg, store):
    name = task_cfg.get("name")
    if name not in TASKS:
        return _result(name or "unknown", "failed", f"Unknown task: {name}")
    start = time.time()
    result = TASKS[name](df, task_cfg, store)
    result["seconds"] = round(time.time() - start, 3)
    return result
