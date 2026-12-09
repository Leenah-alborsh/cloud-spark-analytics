"""Performance evaluation: run the same tasks, on the same data, with the same parameters,
for one cluster size. The runner calls it once per size (1, 2, 4, 8 workers):

    spark-submit --conf spark.cores.max=<2*n> ... benchmark.py --spec spec.json --workers n

Each run times the whole pipeline: read from S3 -> prepare -> task (fit + evaluate).
Results are appended to <output>/bench/runs_w<n>.json after every run.
"""
import argparse
import json
import sys
import time
import traceback

from spark_jobs.analytics import run_task
from spark_jobs.common import Progress, Storage, build_spark, read_dataset, short_error, utc_now
from spark_jobs.dataprep import apply_prep


def wait_for_executors(spark, expected, timeout=600):
    """Block until `expected` executors have registered (the driver is not counted)."""
    sc = spark.sparkContext
    start = time.time()
    count = 0
    while time.time() - start < timeout:
        count = sc._jsc.sc().getExecutorMemoryStatus().size() - 1
        if count >= expected:
            return count
        time.sleep(3)
    raise RuntimeError(f"only {count} of {expected} executors registered after {timeout}s")


def run_benchmark(spec, workers, local=False):
    job_id = spec["job_id"]
    aws = spec.get("aws") or {}
    store = Storage(spec["output"], aws.get("region"))
    progress = Progress(job_id, None if local else aws.get("jobs_table"), aws.get("region"))
    repeats = int(spec.get("repeats", 3))
    warmup = int(spec.get("warmup_runs", 1))
    partitions = int(spec.get("partitions", 64))
    tasks = spec.get("tasks") or []
    no_output = Storage(None)  # task outputs are not saved during timing runs

    spark = build_spark(f"cpds-bench-{job_id}-w{workers}", local=local)
    runs = []
    try:
        if not local and not spark.sparkContext.master.startswith("local"):
            progress.update(f"benchmark: waiting for {workers} executors")
            wait_for_executors(spark, workers)
        for task_cfg in tasks:
            # warm-up runs (JVM start-up, first S3 reads) are recorded but not used in the averages
            for r in range(1 - warmup, repeats + 1):
                label = "warm-up" if r < 1 else f"run {r} of {repeats}"
                progress.update(f"benchmark: {workers} worker(s), {task_cfg['name']} {label}")
                record = {"task": task_cfg["name"], "workers": workers, "run": r, "warmup": r < 1,
                          "started_at": utc_now()}
                start = time.time()
                try:
                    df, _ = read_dataset(spark, spec["dataset"])
                    df, _ = apply_prep(df, spec.get("prep"), spark)
                    df = df.repartition(partitions)
                    result = run_task(df, task_cfg, no_output)
                    record["seconds"] = round(time.time() - start, 3)
                    record["status"] = result.get("status")
                    record["metrics"] = result.get("metrics")
                except Exception as exc:
                    traceback.print_exc()
                    record["seconds"] = None
                    record["status"] = "failed"
                    record["error"] = short_error(exc)
                runs.append(record)
                store.write_json(f"bench/runs_w{workers}.json", runs)
                spark.catalog.clearCache()
        return runs
    finally:
        spark.stop()


def main(argv=None):
    parser = argparse.ArgumentParser()
    parser.add_argument("--spec", required=True)
    parser.add_argument("--workers", type=int, required=True)
    parser.add_argument("--local", action="store_true")
    args = parser.parse_args(argv)
    with open(args.spec) as fh:
        spec = json.load(fh)
    runs = run_benchmark(spec, args.workers, local=args.local)
    failed = [r for r in runs if r.get("status") == "failed"]
    sys.exit(1 if failed and len(failed) == len(runs) else 0)


if __name__ == "__main__":
    main()
