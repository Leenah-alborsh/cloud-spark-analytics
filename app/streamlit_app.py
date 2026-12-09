"""Web application of the Cloud-Based Parallel Data Processing Service.

Pages: Overview, Datasets (upload + basic information), New job (data preparation and
analytics), Jobs & cluster (monitoring and history), Results (view and download) and
Performance (cluster-size experiments).
"""
import json
import os
import sys
from datetime import datetime, timezone

import pandas as pd
import streamlit as st

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(HERE)
for path in (HERE, ROOT):
    if path not in sys.path:
        sys.path.insert(0, path)

from backend import Backend, load_config  # noqa: E402
from spark_jobs.bench_report import aggregate  # noqa: E402
from spark_jobs.naming import TASK_TITLES, TAXI_DERIVED_COLUMNS, TAXI_TASK_DEFAULTS, normalize_name  # noqa: E402

APP_TITLE = "Cloud Spark Analytics"
CFG = load_config()
MAX_APP_WORKERS = int(CFG.get("CPDS_MAX_APP_WORKERS", "4"))
MAX_BENCH_WORKERS = int(CFG.get("CPDS_MAX_BENCH_WORKERS", "8"))
FINAL = ("COMPLETED", "FAILED", "CANCELLED")
STATUS_COLOR = {"QUEUED": "gray", "RUNNING": "blue", "COMPLETED": "green", "FAILED": "red", "CANCELLED": "orange"}
OPERATORS = [">", ">=", "<", "<=", "==", "!=", "between", "in", "contains", "is_null", "not_null"]

st.set_page_config(page_title=APP_TITLE, layout="wide")


# ------------------------------------------------------------------ helpers

@st.cache_resource
def get_backend():
    return Backend(CFG)


def fmt_bytes(n):
    if n is None:
        return "-"
    n = float(n)
    for unit in ("B", "KB", "MB", "GB", "TB"):
        if n < 1024:
            return f"{n:.1f} {unit}" if unit != "B" else f"{int(n)} B"
        n /= 1024
    return f"{n:.1f} PB"


def fmt_seconds(s):
    if s is None or s == "":
        return "-"
    s = float(s)
    if s < 60:
        return f"{s:.1f} s"
    if s < 3600:
        return f"{int(s // 60)} min {int(s % 60)} s"
    return f"{int(s // 3600)} h {int(s % 3600 // 60)} min"


def fmt_int(n):
    return "-" if n is None else f"{int(n):,}"


def status_text(status):
    return f":{STATUS_COLOR.get(status, 'gray')}[**{status}**]"


def require_login():
    password = CFG.get("CPDS_APP_PASSWORD")
    if not password or st.session_state.get("signed_in"):
        return
    st.title(APP_TITLE)
    st.caption("Cloud-Based Parallel Data Processing Service")
    with st.form("login"):
        typed = st.text_input("Password", type="password")
        if st.form_submit_button("Sign in"):
            if typed == password:
                st.session_state["signed_in"] = True
                st.rerun()
            st.error("Wrong password.")
    st.stop()


def columns_of(backend, dataset):
    try:
        return backend.dataset_columns(dataset)
    except Exception as exc:
        st.warning(f"Could not read the dataset columns: {exc}")
        return []


def download_links(backend, files, title="Download outputs"):
    if not files:
        return
    with st.expander(title, expanded=False):
        for f in files:
            if f["name"].endswith(".crc") or f["name"].startswith("prepared/.") or "/." in f["name"]:
                continue
            url = backend.presign(f["path"])
            st.markdown(f"[{f['name']}]({url})  ·  {fmt_bytes(f['size'])}")


# ------------------------------------------------------------------ pages

def page_overview(backend):
    st.title(APP_TITLE)
    st.write(
        "Upload a dataset (CSV, JSON or Parquet), prepare it and run parallel analytics and machine "
        "learning on an Apache Spark cluster in AWS. Files and results are stored in Amazon S3, "
        "jobs are tracked in Amazon DynamoDB, and the Spark cluster runs on Amazon EC2: it starts "
        "when a job is submitted and stops by itself when it has been idle for a while."
    )
    datasets = backend.list_datasets()
    jobs = backend.list_jobs()
    cluster = backend.cluster_instances()
    c1, c2, c3, c4 = st.columns(4)
    c1.metric("Datasets", len(datasets))
    c2.metric("Jobs run", sum(1 for j in jobs if j["status"] in FINAL))
    c3.metric("Jobs waiting or running", sum(1 for j in jobs if j["status"] in ("QUEUED", "RUNNING")))
    c4.metric("Cluster machines on", sum(1 for i in cluster if i["state"] in ("pending", "running")))
    st.subheader("How to use it")
    st.markdown(
        "1. **Datasets**: upload a file and check its basic information, or pick the NYC taxi dataset.\n"
        "2. **New job**: choose data-preparation operations and analytics tasks, then submit.\n"
        "3. **Jobs & cluster**: follow the job status (queued, running, completed, failed) and its history.\n"
        "4. **Results**: view the measures, the prepared data and the output of every task, and download them.\n"
        "5. **Performance**: run the same tasks on 1, 2, 4 and 8 workers and compare speedup and efficiency."
    )
    st.info("A new job may wait 2 to 4 minutes while the Spark machines start. Later jobs start at once "
            f"while the cluster is on. The cluster stops after {CFG.get('CPDS_IDLE_MINUTES', '15')} idle minutes.")


def page_datasets(backend):
    st.title("Datasets")
    st.subheader("Upload a dataset")
    with st.form("upload", clear_on_submit=False):
        uploaded = st.file_uploader("CSV, JSON or Parquet file (up to 200 MB)", type=["csv", "json", "parquet"])
        name = st.text_input("Dataset name (optional)")
        submitted = st.form_submit_button("Upload and inspect", type="primary")
    if submitted:
        if not uploaded:
            st.warning("Choose a file first.")
        else:
            fmt = uploaded.name.rsplit(".", 1)[-1].lower()
            with st.spinner("Uploading to S3 and reading the file..."):
                try:
                    item, info = backend.upload_dataset(name.strip(), uploaded.name, uploaded.getvalue(), fmt)
                except Exception as exc:
                    st.error(f"The file could not be read as {fmt.upper()}: {exc}")
                    item = None
            if item:
                st.success(f"Stored as {item['path']}")
                c1, c2, c3, c4 = st.columns(4)
                c1.metric("Rows", fmt_int(info["rows"]))
                c2.metric("Columns", len(info["columns"]))
                c3.metric("Size", fmt_bytes(info["size_bytes"]))
                c4.metric("Format", fmt.upper())
                st.write("Columns (the *name* column is how Spark will call them):")
                st.dataframe(pd.DataFrame(info["columns"]), hide_index=True, width="stretch")
                st.write("First rows:")
                st.dataframe(info["preview"].head(20), width="stretch")

    st.subheader("Stored datasets")
    datasets = backend.list_datasets()
    if not datasets:
        st.info("No datasets yet.")
        return
    table = pd.DataFrame([{
        "name": d.get("name"), "id": d["dataset_id"], "format": d.get("format"), "rows": fmt_int(d.get("rows")) if d.get("rows") not in (None, "") else "-",
        "size": fmt_bytes(d.get("size_bytes")), "files": d.get("files"), "added": d.get("uploaded_at"),
        "source": d.get("source"),
    } for d in datasets])
    st.dataframe(table, hide_index=True, width="stretch")
    choice = st.selectbox("Details of", datasets, format_func=lambda d: f"{d.get('name')} ({d['dataset_id']})")
    if choice:
        cols = columns_of(backend, choice)
        st.write(f"Location: `{choice['path']}`")
        if cols:
            st.dataframe(pd.DataFrame(cols), hide_index=True, width="stretch")
        if choice["dataset_id"].startswith("ds-"):
            if st.button("Delete this dataset", key=f"del-{choice['dataset_id']}"):
                backend.delete_dataset(choice)
                st.success("Deleted.")
                st.rerun()


def _names(cols, kinds=None):
    return [c["name"] for c in cols if kinds is None or c["kind"] in kinds]


def page_new_job(backend):
    st.title("New job")
    datasets = backend.list_datasets()
    if not datasets:
        st.info("Upload a dataset first (Datasets page).")
        return
    dataset = st.selectbox("Dataset", datasets, format_func=lambda d: f"{d.get('name')} ({d['dataset_id']})")
    cols = columns_of(backend, dataset)
    c1, c2, c3 = st.columns(3)
    c1.metric("Rows", fmt_int(dataset.get("rows")))
    c2.metric("Columns", len(cols))
    c3.metric("Size", fmt_bytes(dataset.get("size_bytes")))

    is_taxi = dataset.get("preset") == "nyc_taxi"
    kid = dataset["dataset_id"]  # widget keys per dataset, so defaults refresh when the dataset changes
    st.header("1. Data preparation")
    taxi = st.toggle("NYC taxi preset: derive trip features (duration, hour, day type, bands, boroughs) "
                     "and remove invalid trips", value=is_taxi, disabled=not is_taxi,
                     help="Only for the NYC taxi dataset.")
    with st.expander("Rename columns", expanded=False):
        rename_df = st.data_editor(pd.DataFrame({"column": [c["name"] for c in cols], "new name": [""] * len(cols)}),
                                   hide_index=True, width="stretch", disabled=["column"], key=f"ren-{dataset['dataset_id']}")
    renames = {r["column"]: normalize_name(r["new name"]) for _, r in rename_df.iterrows()
               if str(r["new name"] or "").strip()}
    working = [dict(c, name=renames.get(c["name"], c["name"])) for c in cols]
    if taxi:
        working += [{"name": n, "kind": k} for n, k in TAXI_DERIVED_COLUMNS.items()]
    all_names = _names(working)
    numeric = _names(working, ("numeric",))
    text = _names(working, ("text",))
    times = _names(working, ("datetime",))

    c1, c2 = st.columns(2)
    with c1:
        strategy = st.selectbox("Missing values", ["none", "drop_rows", "fill_mean", "fill_median", "fill_value"],
                                index=3 if taxi else 0,
                                format_func={"none": "Keep them", "drop_rows": "Drop rows with missing values",
                                             "fill_mean": "Fill numbers with the mean (text with 'unknown')",
                                             "fill_median": "Fill numbers with the median (text with 'unknown')",
                                             "fill_value": "Fill with a value"}.get)
        missing_cols = st.multiselect("Columns for missing-value handling (empty = all)", all_names,
                                      default=["passenger_count"] if taxi and "passenger_count" in all_names else [])
        fill_value = st.text_input("Fill value", "0") if strategy == "fill_value" else None
    with c2:
        drop_dup = st.checkbox("Remove duplicate rows", value=True)
        dup_measure = st.checkbox("Count duplicate rows in the measures (one extra pass over the data)", value=True)
        save_prepared = st.checkbox("Save the prepared data as Parquet", value=True)
        fraction = st.slider("Use a random sample of the rows", 0.01, 1.0, 1.0, 0.01,
                             help="1.0 = all rows. A smaller sample makes a quick test run.")
    st.write("Filters (all must be true):")
    filters_df = st.data_editor(pd.DataFrame({"column": pd.Series([], dtype="str"), "operator": pd.Series([], dtype="str"),
                                              "value": pd.Series([], dtype="str")}),
                                num_rows="dynamic", hide_index=True, width="stretch",
                                column_config={"column": st.column_config.SelectboxColumn(options=all_names),
                                               "operator": st.column_config.SelectboxColumn(options=OPERATORS)},
                                key=f"flt-{dataset['dataset_id']}")
    filters = [{"column": r["column"], "op": r["operator"] or "==", "value": "" if pd.isna(r["value"]) else str(r["value"])}
               for _, r in filters_df.iterrows() if isinstance(r["column"], str) and r["column"]]

    prep = {"rename": renames, "missing": {"strategy": strategy, "columns": missing_cols, "value": fill_value},
            "filters": filters, "drop_duplicates": drop_dup, "duplicates_measure": dup_measure,
            "save_prepared": save_prepared, "sample_fraction": fraction}
    if taxi:
        prep.update({"taxi_features": True, "taxi_clean": True, "zones_path": dataset.get("zones_path"),
                     "date_from": dataset.get("date_from"), "date_to": dataset.get("date_to")})

    st.header("2. Analytics and machine learning")
    defaults = TAXI_TASK_DEFAULTS if taxi else {}

    def pick(options, wanted):
        return [w for w in (wanted or []) if w in options]

    tasks = []
    with st.expander(TASK_TITLES["supervised"], expanded=True):
        if st.checkbox("Run this task", value=True, key=f"t-sup-{kid}"):
            d = defaults.get("supervised", {})
            target = st.selectbox("Target column (what to predict)", [""] + all_names,
                                  index=([""] + all_names).index(d["target"]) if d.get("target") in all_names else 0)
            feats = st.multiselect("Feature columns", [n for n in numeric + text if n != target],
                                   default=pick([n for n in numeric + text if n != target], d.get("features")))
            c1, c2, c3, c4 = st.columns(4)
            model = c1.selectbox("Model", ["rf", "linear", "gbt"],
                                 format_func={"rf": "Random forest", "linear": "Linear / logistic regression",
                                              "gbt": "Gradient-boosted trees (regression only)"}.get)
            mode = c2.selectbox("Problem type", ["auto", "regression", "classification"])
            trees = c3.number_input("Trees", 5, 200, 20)
            depth = c4.number_input("Max depth", 2, 15, 6)
            tasks.append({"name": "supervised", "target": target, "features": feats, "model": model,
                          "mode": mode, "num_trees": int(trees), "max_depth": int(depth), "train_ratio": 0.8})
    with st.expander(TASK_TITLES["kmeans"], expanded=True):
        if st.checkbox("Run this task", value=True, key=f"t-km-{kid}"):
            d = defaults.get("kmeans", {})
            feats = st.multiselect("Numeric features", numeric, default=pick(numeric, d.get("features")), key=f"km-f-{kid}")
            c1, c2 = st.columns(2)
            k = c1.slider("Number of clusters (k)", 2, 15, int(d.get("k", 5)))
            iters = c2.slider("Max iterations", 5, 50, 20)
            tasks.append({"name": "kmeans", "features": feats, "k": k, "max_iter": iters})
    with st.expander(TASK_TITLES["time_aggregation"], expanded=True):
        if st.checkbox("Run this task", value=True, key=f"t-ta-{kid}"):
            d = defaults.get("time_aggregation", {})
            options = times + [n for n in text if n not in times]
            tcol = st.selectbox("Date/time column", [""] + options,
                                index=([""] + options).index(d["time_column"]) if d.get("time_column") in options else (1 if times else 0))
            vals = st.multiselect("Numeric values to aggregate", numeric, default=pick(numeric, d.get("value_columns")), key=f"ta-v-{kid}")
            group = st.selectbox("If there is no usable date/time: aggregate by this column instead", [""] + text)
            tasks.append({"name": "time_aggregation", "time_column": tcol, "value_columns": vals, "group_column": group})
    with st.expander(TASK_TITLES["fpgrowth"], expanded=True):
        if st.checkbox("Run this task", value=True, key=f"t-fp-{kid}"):
            d = defaults.get("fpgrowth", {})
            items = st.multiselect("Categorical columns (items)", text, default=pick(text, d.get("columns")), key=f"fp-c-{kid}")
            buckets = st.multiselect("Numeric columns to turn into low / medium / high", numeric,
                                     default=pick(numeric, d.get("bucket_columns")), key=f"fp-b-{kid}")
            c1, c2 = st.columns(2)
            support = c1.slider("Minimum support", 0.01, 0.5, 0.05, 0.01)
            confidence = c2.slider("Minimum confidence", 0.1, 0.9, 0.3, 0.05)
            tasks.append({"name": "fpgrowth", "columns": items, "bucket_columns": buckets,
                          "min_support": support, "min_confidence": confidence})
    with st.expander(TASK_TITLES["correlation"], expanded=False):
        if st.checkbox("Run this task", value=True, key=f"t-co-{kid}"):
            d = defaults.get("correlation", {})
            cc = st.multiselect("Numeric columns (empty = first 12 numeric)", numeric,
                                default=pick(numeric, d.get("columns")), key=f"co-c-{kid}")
            tasks.append({"name": "correlation", "columns": cc})

    st.header("3. Cluster")
    workers = st.slider("Spark workers for this job (2 vCPU, 8 GB each)", 1, MAX_APP_WORKERS, min(2, MAX_APP_WORKERS))
    st.caption("The service starts the Spark master and the workers on EC2 if they are not already running.")
    if st.button("Submit the job", type="primary"):
        if not tasks:
            st.warning("Select at least one task.")
            return
        job_id = backend.create_job(dataset, prep, tasks, workers)
        try:
            result = backend.ensure_cluster(workers)
            started = ", ".join(result["launched"]) or "the cluster is already running"
            st.success(f"Job {job_id} is queued ({started}). Follow it on the Jobs & cluster page.")
        except Exception as exc:
            st.error(f"The job is queued but the cluster could not start: {exc}")


def _cluster_panel(backend):
    instances = backend.cluster_instances()
    on = [i for i in instances if i["state"] in ("pending", "running")]
    master = next((i for i in on if i["role"] == "master"), None)
    c1, c2, c3 = st.columns(3)
    c1.metric("Master", master["state"] if master else "off")
    c2.metric("Workers", sum(1 for i in on if i["role"] == "worker"))
    spark = backend.master_status(master["private_ip"]) if master and master["state"] == "running" else None
    c3.metric("Spark workers alive", spark.get("aliveworkers", "-") if spark else "-")
    beat = backend.heartbeat()
    running = [j for j in backend.list_jobs() if j.get("status") == "RUNNING"]
    if master and running:
        st.caption(f"Busy: running {running[0]['job_id']}. The cluster stops by itself "
                   "15 minutes after the last job ends.")
    elif master and beat and beat.get("idle_seconds") is not None and not beat.get("current_job"):
        age = 0
        try:
            age = (datetime.now(timezone.utc) - datetime.strptime(beat.get("updated_at", ""), "%Y-%m-%dT%H:%M:%SZ")
                   .replace(tzinfo=timezone.utc)).total_seconds()
        except ValueError:
            pass
        left = max(0, beat.get("idle_limit_seconds", 900) - beat["idle_seconds"] - age)
        st.caption(f"Idle cluster: it stops in about {fmt_seconds(left)} unless a new job arrives.")
    if instances:
        st.dataframe(pd.DataFrame(instances)[["role", "state", "type", "private_ip", "public_ip", "launched", "id"]],
                     hide_index=True, width="stretch")
    if spark and spark.get("activeapps"):
        apps = [{"application": a.get("name"), "id": a.get("id"), "cores": a.get("cores"),
                 "state": a.get("state"), "running for": fmt_seconds((a.get("duration") or 0) / 1000)}
                for a in spark["activeapps"]]
        st.write("Spark applications running now:")
        st.dataframe(pd.DataFrame(apps), hide_index=True, width="stretch")
    if master and master.get("public_ip"):
        st.caption(f"Spark master web UI: http://{master['public_ip']}:8080 (open port 8080 for your IP "
                   "in the cluster security group to see it).")
    return on


@st.fragment(run_every="10s")
def _live_jobs(backend):
    jobs = backend.list_jobs()
    if not jobs:
        st.info("No jobs yet.")
        return
    rows = [{
        "job": j["job_id"], "type": j.get("type"), "dataset": j.get("dataset_name"), "status": j["status"],
        "progress": j.get("progress"), "workers": j.get("workers"), "submitted": j.get("created_at"),
        "started": j.get("started_at"), "finished": j.get("finished_at"),
        "duration": fmt_seconds(j.get("duration_sec")) if j.get("duration_sec") is not None else "-",
        "error": (j.get("error") or "")[:120],
    } for j in jobs]
    st.dataframe(pd.DataFrame(rows), hide_index=True, width="stretch",
                 column_config={"status": st.column_config.TextColumn(width="small")})
    st.caption(f"Updated {datetime.now(timezone.utc):%H:%M:%S} UTC, refreshes every 10 seconds.")


def page_jobs(backend):
    st.title("Jobs & cluster")
    try:
        for action in backend.reconcile():
            st.info(action)
    except Exception as exc:
        st.warning(f"Cluster check failed: {exc}")
    st.subheader("Spark cluster on EC2")
    on = _cluster_panel(backend)
    c1, c2, _ = st.columns([1, 1, 3])
    with c1:
        n = st.number_input("Workers", 1, MAX_BENCH_WORKERS, 2)
        if st.button("Start cluster"):
            st.write(backend.ensure_cluster(int(n)))
    with c2:
        st.write("")
        st.write("")
        if st.button("Stop cluster now", disabled=not on):
            ids = backend.stop_cluster()
            st.success(f"Terminating {len(ids)} machine(s).")

    st.subheader("Job history")
    _live_jobs(backend)

    jobs = backend.list_jobs()
    if not jobs:
        return
    st.subheader("Job details")
    job = st.selectbox("Job", jobs, format_func=lambda j: f"{j['job_id']} · {j['status']} · {j.get('dataset_name')}")
    job = backend.get_job(job["job_id"])
    st.markdown(f"Status: {status_text(job['status'])} · {job.get('progress', '')}")
    c1, c2, c3, c4 = st.columns(4)
    c1.write(f"Submitted: {job.get('created_at', '-')}")
    c2.write(f"Started: {job.get('started_at', '-')}")
    c3.write(f"Finished: {job.get('finished_at', '-')}")
    c4.write(f"Duration: {fmt_seconds(job.get('duration_sec')) if job.get('duration_sec') is not None else '-'}")
    if job.get("error"):
        st.error(job["error"])
    if job["status"] in ("QUEUED", "RUNNING") and st.button("Cancel this job"):
        backend.cancel_job(job["job_id"])
        st.rerun()
    with st.expander("Job specification (what was submitted)"):
        st.json(json.loads(job.get("spec", "{}")))
    log = None
    try:
        log = backend.read_bytes(job["output_prefix"] + "logs/driver.log", max_bytes=20000)
    except Exception:
        pass
    if log:
        with st.expander("Driver log (last 20 KB)"):
            st.code(log.decode("utf-8", errors="replace"))


def _show_table(df, chart=None, x=None, y=None, **kwargs):
    if df is None or df.empty:
        st.caption("No rows.")
        return
    if chart == "bar":
        st.bar_chart(df, x=x, y=y, **kwargs)
    elif chart == "line":
        st.line_chart(df, x=x, y=y, **kwargs)
    st.dataframe(df, hide_index=True, width="stretch")


def _render_task(backend, out, task):
    name = task.get("task")
    status = task.get("status")
    if status in ("skipped", "failed"):
        (st.warning if status == "skipped" else st.error)(f"{status.upper()}: {task.get('reason', '')}")
        return
    if status == "replaced":
        st.warning(task.get("reason", ""))
        for f in task.get("files", []):
            _show_table(backend.read_csv(f))
        return
    for note in task.get("notes") or []:
        st.caption(note)
    base = f"{out}{name}/"
    metrics = task.get("metrics") or {}
    if name == "supervised":
        st.write(f"Problem: **{task.get('mode')}** · model: **{task.get('model')}** · target: **{task.get('target')}**")
        keys = ["rmse", "mae", "r2"] if task.get("mode") == "regression" else ["accuracy", "f1", "weightedPrecision", "weightedRecall"]
        cols = st.columns(len(keys) + 1)
        for col, key in zip(cols, keys):
            col.metric(key.upper() if len(key) < 4 else key, f"{metrics.get(key, 0):.4f}")
        cols[-1].metric("Test rows", fmt_int(metrics.get("test_rows")))
        st.write("Feature importance:")
        _show_table(backend.read_csv(base + "feature_importance.csv"), "bar", "feature", "importance", horizontal=True)
        st.write("Sample of predictions on the test set:")
        preds = backend.read_csv(base + "predictions_sample.csv")
        if preds is not None and task.get("mode") == "regression":
            st.scatter_chart(preds, x="actual", y="prediction")
        _show_table(preds)
    elif name == "kmeans":
        c1, c2, c3, c4 = st.columns(4)
        c1.metric("k", metrics.get("k"))
        c2.metric("Silhouette", f"{metrics.get('silhouette') or 0:.3f}")
        c3.metric("Iterations", metrics.get("iterations"))
        c4.metric("Rows clustered", fmt_int(metrics.get("rows")))
        st.write("Cluster profiles (size and average of each feature):")
        _show_table(backend.read_csv(base + "cluster_profiles.csv"), "bar", "cluster", "size")
    elif name == "time_aggregation":
        c1, c2 = st.columns(2)
        c1.metric("Busiest hour", metrics.get("busiest_hour"))
        c2.metric("Busiest day", metrics.get("busiest_day"))
        t1, t2, t3, t4 = st.tabs(["By hour", "By day of week", "By date", "By month"])
        with t1:
            _show_table(backend.read_csv(base + "by_hour.csv"), "bar", "hour", "records")
        with t2:
            _show_table(backend.read_csv(base + "by_day_of_week.csv"), "bar", "day_name", "records", sort=False)
        with t3:
            _show_table(backend.read_csv(base + "by_date.csv"), "line", "date", "records")
        with t4:
            _show_table(backend.read_csv(base + "by_month.csv"))
    elif name == "fpgrowth":
        c1, c2, c3 = st.columns(3)
        c1.metric("Transactions", fmt_int(metrics.get("transactions")))
        c2.metric("Min support", metrics.get("min_support"))
        c3.metric("Min confidence", metrics.get("min_confidence"))
        st.write("Association rules (sorted by lift):")
        _show_table(backend.read_csv(base + "association_rules.csv"))
        st.write("Frequent itemsets:")
        _show_table(backend.read_csv(base + "frequent_itemsets.csv"))
    elif name == "correlation":
        st.write("Pearson correlation matrix:")
        _show_table(backend.read_csv(base + "correlation_matrix.csv"))
        st.write("Strongest pairs:")
        _show_table(backend.read_csv(base + "top_pairs.csv"))
    if task.get("seconds") is not None:
        st.caption(f"Task time on the cluster: {fmt_seconds(task['seconds'])}")


def page_results(backend):
    st.title("Results")
    jobs = [j for j in backend.list_jobs() if j.get("type") != "benchmark" and j["status"] in ("COMPLETED", "FAILED")]
    if not jobs:
        st.info("No finished jobs yet.")
        return
    job = st.selectbox("Job", jobs, format_func=lambda j: f"{j['job_id']} · {j['status']} · {j.get('dataset_name')}")
    out = job["output_prefix"]
    summary = backend.read_json(out + "summary.json")
    if not summary:
        st.warning("This job has no results (it failed before writing them).")
        if job.get("error"):
            st.error(job["error"])
        return
    st.markdown(f"Status: {status_text(job['status'])} · Spark {summary.get('spark', {}).get('version', '')} · "
                f"{summary.get('spark', {}).get('cores', '?')} cores · {summary.get('partitions', '?')} partitions")
    measures = backend.read_json(out + "measures.json") or {}
    before, after = measures.get("before") or {}, measures.get("after") or {}

    st.header("Dataset measures")
    c1, c2, c3, c4, c5 = st.columns(5)
    c1.metric("Rows (raw)", fmt_int(before.get("rows")))
    c2.metric("Rows (prepared)", fmt_int(after.get("rows")), delta=(after.get("rows") or 0) - (before.get("rows") or 0))
    c3.metric("Columns (raw / prepared)", f"{before.get('columns', '-')} / {after.get('columns', '-')}")
    c4.metric("Dataset size", fmt_bytes(before.get("size_bytes")))
    c5.metric("Duplicate rows (raw)", fmt_int(before.get("duplicate_rows")))
    t1, t2 = st.tabs(["Column measures, raw data", "Column measures, prepared data"])
    with t1:
        _show_table(backend.read_csv(out + "column_profile_before.csv"))
    with t2:
        _show_table(backend.read_csv(out + "column_profile_after.csv"))
    with st.expander("Preparation steps applied", expanded=True):
        for step in summary.get("prep_applied") or ["no operations"]:
            st.write(f"- {step}")
    with st.expander("Prepared data (first rows)"):
        _show_table(backend.read_csv(out + "prepared_sample.csv"))

    st.header("Analytics results")
    tasks = summary.get("tasks") or []
    if tasks:
        tabs = st.tabs([TASK_TITLES.get(t.get("task"), t.get("task")) for t in tasks])
        for tab, task in zip(tabs, tasks):
            with tab:
                _render_task(backend, out, task)
    timings = summary.get("timings_seconds") or {}
    if timings:
        st.caption("Stage times: " + ", ".join(f"{k} {fmt_seconds(v)}" for k, v in timings.items()))
    download_links(backend, backend.list_results(out), "Download all outputs (CSV, JSON, Parquet, log)")


def page_performance(backend):
    st.title("Performance evaluation")
    st.write("Runs the same tasks on the same data with the same parameters on clusters of different sizes. "
             "Each configuration is run several times; the table uses the median time. "
             "Speedup = T1 / Tn and Efficiency = Speedup / n (baseline: the smallest cluster).")
    datasets = backend.list_datasets()
    with st.expander("Run a new benchmark", expanded=False):
        if not datasets:
            st.info("Add a dataset first.")
        else:
            taxi_first = sorted(datasets, key=lambda d: d.get("preset") != "nyc_taxi")
            dataset = st.selectbox("Dataset", taxi_first, format_func=lambda d: f"{d.get('name')} ({d['dataset_id']})", key="b-ds")
            is_taxi = dataset.get("preset") == "nyc_taxi"
            cols = columns_of(backend, dataset)
            working = cols + ([{"name": n, "kind": k} for n, k in TAXI_DERIVED_COLUMNS.items()] if is_taxi else [])
            numeric = _names(working, ("numeric",))
            text = _names(working, ("text",))
            counts = st.multiselect("Cluster sizes (workers)", [1, 2, 4, 8], default=[1, 2, 4, 8])
            c1, c2, c3 = st.columns(3)
            repeats = c1.number_input("Timed runs per size", 1, 10, 3)
            warmup = c2.number_input("Warm-up runs (not counted)", 0, 3, 1)
            partitions = c3.number_input("Partitions", 8, 512, 64)
            chosen = st.multiselect("Tasks", ["kmeans", "supervised"], default=["kmeans", "supervised"],
                                    format_func=TASK_TITLES.get)
            d = TAXI_TASK_DEFAULTS if is_taxi else {}
            tasks = []
            if "kmeans" in chosen:
                feats = st.multiselect("K-Means features", numeric,
                                       default=[f for f in d.get("kmeans", {}).get("features", []) if f in numeric])
                k = st.slider("k", 2, 15, 8)
                tasks.append({"name": "kmeans", "features": feats, "k": k, "max_iter": 20})
            if "supervised" in chosen:
                target = st.selectbox("Target", numeric + text, index=(numeric + text).index("fare_amount")
                                      if "fare_amount" in numeric else 0)
                feats = st.multiselect("Features", [n for n in numeric if n != target],
                                       default=[f for f in d.get("supervised", {}).get("features", []) if f in numeric and f != target])
                tasks.append({"name": "supervised", "target": target, "features": feats, "model": "rf",
                              "num_trees": 20, "max_depth": 6})
            prep = {"taxi_features": True, "taxi_clean": True, "zones_path": dataset.get("zones_path"),
                    "date_from": dataset.get("date_from"), "date_to": dataset.get("date_to")} if is_taxi else {}
            st.caption(f"This starts 1 master and {max(counts) if counts else 0} workers until the benchmark ends.")
            if st.button("Run the benchmark", type="primary", disabled=not (counts and tasks)):
                spec = {"worker_counts": sorted(counts), "repeats": int(repeats), "warmup_runs": int(warmup),
                        "partitions": int(partitions)}
                job_id = backend.create_job(dataset, prep, tasks, max(counts), "benchmark", spec)
                result = backend.ensure_cluster(max(counts))
                st.success(f"Benchmark {job_id} queued ({', '.join(result['launched']) or 'cluster already on'}).")

    jobs = [j for j in backend.list_jobs() if j.get("type") == "benchmark"]
    if not jobs:
        st.info("No benchmark has been run yet.")
        return
    job = st.selectbox("Benchmark", jobs, format_func=lambda j: f"{j['job_id']} · {j['status']} · {j.get('progress', '')}")
    out = job["output_prefix"]
    summary = backend.read_json(out + "bench/summary.json")
    if summary:
        table, runs = summary.get("table") or [], summary.get("runs") or []
    else:  # still running: build the table from the runs saved so far
        runs = []
        for n in (1, 2, 4, 8):
            runs += backend.read_json(out + f"bench/runs_w{n}.json") or []
        table = aggregate(runs)
        st.caption("Partial results (the benchmark is still running or did not finish).")
    if not table:
        st.info("No timed runs yet.")
        return
    df = pd.DataFrame(table)
    for task in df["task"].unique():
        part = df[df["task"] == task].sort_values("workers")
        st.subheader(TASK_TITLES.get(task, task))
        report = part[["workers", "median_seconds", "mean_seconds", "speedup", "efficiency", "runs"]].rename(columns={
            "workers": "Cluster size (workers)", "median_seconds": "Execution time (s, median)",
            "mean_seconds": "Mean (s)", "speedup": "Speedup", "efficiency": "Efficiency", "runs": "Runs"})
        st.dataframe(report, hide_index=True, width="stretch")
        c1, c2 = st.columns(2)
        with c1:
            st.write("Execution time vs. workers")
            st.line_chart(part, x="workers", y="median_seconds")
        with c2:
            st.write("Speedup vs. ideal")
            chart = pd.DataFrame({"workers": part["workers"], "measured": part["speedup"],
                                  "ideal": part["workers"] / part["workers"].min()})
            st.line_chart(chart, x="workers", y=["measured", "ideal"])
    with st.expander("All runs"):
        st.dataframe(pd.DataFrame(runs).drop(columns=["metrics"], errors="ignore"), hide_index=True, width="stretch")
    download_links(backend, backend.list_results(out + "bench/"), "Download benchmark files")


PAGES = {
    "Overview": page_overview,
    "Datasets": page_datasets,
    "New job": page_new_job,
    "Jobs & cluster": page_jobs,
    "Results": page_results,
    "Performance": page_performance,
}


def main():
    require_login()
    backend = get_backend()
    with st.sidebar:
        st.markdown(f"### {APP_TITLE}")
        st.caption("Cloud-Based Parallel Data Processing Service")
        page = st.radio("Page", list(PAGES), label_visibility="collapsed")
        st.divider()
        st.caption(f"Region {backend.region} · bucket {backend.bucket}")
        if CFG.get("CPDS_APP_PASSWORD") and st.button("Sign out"):
            st.session_state.clear()
            st.rerun()
    PAGES[page](backend)


main()
