"""Entry point of an analysis job: read -> measure -> prepare -> measure -> analytics -> save.

Run on the cluster by the runner:
    spark-submit ... job_main.py --spec /tmp/cpds/<job_id>.json
Run locally in tests:
    python -m spark_jobs.job_main --spec spec.json --local
"""
import argparse
import json
import os
import sys
import traceback

from pyspark import StorageLevel

from spark_jobs.common import (Progress, Storage, Timer, build_spark, read_dataset, short_error,
                               total_cores, utc_now)
from spark_jobs.dataprep import PROFILE_CSV_HEADER, apply_prep, profile, profile_rows
from spark_jobs.analytics import run_task


def run_job(spec, local=False):
    job_id = spec["job_id"]
    aws = spec.get("aws") or {}
    store = Storage(spec["output"], aws.get("region"))
    progress = Progress(job_id, None if local else aws.get("jobs_table"), aws.get("region"))
    prep = spec.get("prep") or {}
    timer = Timer()
    summary = {"job_id": job_id, "started_at": utc_now(), "dataset": spec.get("dataset"),
               "prep_requested": prep, "tasks": [], "status": "running"}
    spark = None
    try:
        progress.update("starting Spark")
        with timer.section("spark_start"):
            spark = build_spark(f"cpds-{job_id}", local=local)
        summary["spark"] = {"version": spark.version, "master": spark.sparkContext.master,
                            "cores": total_cores(spark), "app_id": spark.sparkContext.applicationId}

        progress.update("reading the dataset")
        with timer.section("read"):
            raw, info = read_dataset(spark, spec["dataset"])
        summary["input"] = info

        progress.update("measuring the raw data")
        with timer.section("measures_before"):
            before = profile(raw, info["size_bytes"], with_duplicates=prep.get("duplicates_measure", True))
        summary["measures_before"] = {k: v for k, v in before.items() if k != "column_profiles"}

        progress.update("preparing the data")
        with timer.section("prepare"):
            prepared, applied = apply_prep(raw, prep, spark)
            partitions = max(prepared.rdd.getNumPartitions(), total_cores(spark) * 3)
            prepared = prepared.repartition(partitions).persist(StorageLevel.MEMORY_AND_DISK)
        summary["prep_applied"] = applied
        summary["partitions"] = partitions

        progress.update("measuring the prepared data")
        with timer.section("measures_after"):
            after = profile(prepared, None, with_duplicates=False)
        summary["measures_after"] = {k: v for k, v in after.items() if k != "column_profiles"}

        store.write_json("measures.json", {"before": before, "after": after, "operations": applied})
        store.write_rows_csv("column_profile_before.csv", PROFILE_CSV_HEADER, profile_rows(before))
        store.write_rows_csv("column_profile_after.csv", PROFILE_CSV_HEADER, profile_rows(after))
        store.write_df_csv("prepared_sample.csv", prepared, limit=1000)

        if prep.get("save_prepared", True):
            progress.update("saving the prepared data")
            with timer.section("save_prepared"):
                prepared.write.mode("overwrite").parquet(store.spark_path("prepared/"))
            summary["prepared_path"] = store.path("prepared/")

        tasks = spec.get("tasks") or []
        for i, task_cfg in enumerate(tasks, start=1):
            progress.update(f"task {i} of {len(tasks)}: {task_cfg.get('name')}")
            try:
                result = run_task(prepared, task_cfg, store)
            except Exception as exc:
                traceback.print_exc()
                result = {"task": task_cfg.get("name"), "status": "failed", "reason": short_error(exc)}
            summary["tasks"].append(result)

        failed = [t["task"] for t in summary["tasks"] if t.get("status") == "failed"]
        summary["status"] = "completed_with_errors" if failed else "completed"
        progress.update("finished" if not failed else f"finished, failed tasks: {', '.join(failed)}")
        return summary
    except Exception as exc:
        traceback.print_exc()
        summary["status"] = "failed"
        summary["error"] = short_error(exc, 1500)
        error_file = os.environ.get("CPDS_ERROR_FILE")
        if error_file:
            with open(error_file, "w") as fh:
                fh.write(summary["error"])
        raise
    finally:
        summary["finished_at"] = utc_now()
        summary["timings_seconds"] = timer.seconds
        try:
            store.write_json("summary.json", summary)
        except Exception as exc:
            print(f"could not write summary.json: {exc}", file=sys.stderr)
        if spark is not None:
            spark.stop()


def main(argv=None):
    parser = argparse.ArgumentParser()
    parser.add_argument("--spec", required=True, help="path of the job spec JSON file")
    parser.add_argument("--local", action="store_true", help="run with a local Spark master (tests)")
    args = parser.parse_args(argv)
    with open(args.spec) as fh:
        spec = json.load(fh)
    try:
        run_job(spec, local=args.local)
    except Exception:
        sys.exit(1)


if __name__ == "__main__":
    main()
