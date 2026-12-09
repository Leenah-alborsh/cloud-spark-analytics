#!/usr/bin/env python3
"""Job runner on the Spark master node.

Loop: take the oldest QUEUED job from DynamoDB, wait until enough Spark workers are alive,
run it with spark-submit, upload the driver log to S3 and mark the job COMPLETED, FAILED or
CANCELLED. When no job has run for CPDS_IDLE_MINUTES, it terminates the whole cluster
(the workers and this master), so the cluster only costs money while it is used.
"""
import json
import os
import signal
import socket
import subprocess
import sys
import time
import traceback
import urllib.request
from datetime import datetime, timezone
from decimal import Decimal


def load_env(path):
    if not path or not os.path.exists(path):
        return
    with open(path) as fh:
        for line in fh:
            line = line.strip()
            if not line or line.startswith("#") or "=" not in line:
                continue
            key, value = line.split("=", 1)
            os.environ.setdefault(key.strip(), value.strip().strip('"').strip("'"))


for _path in (os.environ.get("CPDS_CONFIG"), "/etc/cpds-node.env", "/opt/cpds/config/cpds.env"):
    load_env(_path)

import boto3  # noqa: E402
from boto3.dynamodb.conditions import Attr  # noqa: E402
from botocore.exceptions import ClientError  # noqa: E402

REGION = os.environ["CPDS_REGION"]
BUCKET = os.environ["CPDS_BUCKET"]
JOBS_TABLE = os.environ["CPDS_JOBS_TABLE"]
PROJECT = os.environ.get("CPDS_PROJECT", "cpds")
MASTER_IP = os.environ.get("CPDS_MASTER_IP", "127.0.0.1")
SPARK_MASTER = os.environ.get("CPDS_SPARK_MASTER", f"spark://{MASTER_IP}:7077")
MASTER_JSON = os.environ.get("CPDS_MASTER_JSON_URL", f"http://{MASTER_IP}:8080/json/")
SPARK_SUBMIT = os.environ.get("CPDS_SPARK_SUBMIT", "spark-submit")
CODE_DIR = os.environ.get("CPDS_CODE_DIR", "/opt/cpds")
WORK_DIR = os.environ.get("CPDS_WORK_DIR", "/tmp/cpds")
CORES = int(os.environ.get("CPDS_CORES_PER_WORKER", "2"))
EXECUTOR_MEMORY = os.environ.get("CPDS_EXECUTOR_MEMORY", "5g")
DRIVER_MEMORY = os.environ.get("CPDS_DRIVER_MEMORY", "3g")
IDLE_MINUTES = float(os.environ.get("CPDS_IDLE_MINUTES", "15"))
MAX_CLUSTER_HOURS = float(os.environ.get("CPDS_MAX_CLUSTER_HOURS", "6"))
JOB_TIMEOUT_HOURS = float(os.environ.get("CPDS_JOB_TIMEOUT_HOURS", "4"))
LOCAL = SPARK_MASTER.startswith("local")
POLL_SECONDS = 5

sys.path.insert(0, CODE_DIR)
from spark_jobs.bench_report import aggregate, to_csv  # noqa: E402


def now():
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def log(message):
    print(f"{now()} {message}", flush=True)


def s3_split(path):
    rest = path.replace("s3a://", "s3://", 1)[len("s3://"):]
    bucket, _, key = rest.partition("/")
    return bucket, key


def imds(path):
    token_req = urllib.request.Request("http://169.254.169.254/latest/api/token", method="PUT",
                                       headers={"X-aws-ec2-metadata-token-ttl-seconds": "60"})
    token = urllib.request.urlopen(token_req, timeout=3).read().decode()
    req = urllib.request.Request(f"http://169.254.169.254/latest/meta-data/{path}",
                                 headers={"X-aws-ec2-metadata-token": token})
    return urllib.request.urlopen(req, timeout=3).read().decode()


class Runner:
    def __init__(self):
        self.table = boto3.resource("dynamodb", region_name=REGION).Table(JOBS_TABLE)
        self.s3 = boto3.client("s3", region_name=REGION)
        self.ec2 = boto3.client("ec2", region_name=REGION)
        self.started = time.time()
        self.last_activity = time.time()
        self.current_job = None
        self.claimed_at = None
        self.last_beat = 0.0

    # ------------------------------------------------------------ DynamoDB helpers

    def update(self, job_id, **fields):
        names, values, parts = {}, {}, []
        for i, (key, value) in enumerate(fields.items()):
            if isinstance(value, float):
                value = Decimal(str(round(value, 3)))
            names[f"#k{i}"] = key
            values[f":v{i}"] = value
            parts.append(f"#k{i} = :v{i}")
        self.table.update_item(Key={"job_id": job_id}, UpdateExpression="SET " + ", ".join(parts),
                               ExpressionAttributeNames=names, ExpressionAttributeValues=values)

    def status_of(self, job_id):
        item = self.table.get_item(Key={"job_id": job_id}, ConsistentRead=True).get("Item") or {}
        return item.get("status")

    def queued_jobs(self):
        items, kwargs = [], {"FilterExpression": Attr("status").eq("QUEUED")}
        while True:
            resp = self.table.scan(**kwargs)
            items += resp.get("Items", [])
            if "LastEvaluatedKey" not in resp:
                break
            kwargs["ExclusiveStartKey"] = resp["LastEvaluatedKey"]
        return sorted(items, key=lambda j: j.get("created_at", ""))

    def claim(self, job):
        try:
            self.table.update_item(
                Key={"job_id": job["job_id"]},
                UpdateExpression="SET #s = :running, started_at = :t, progress = :p, runner_host = :h",
                ConditionExpression="#s = :queued",
                ExpressionAttributeNames={"#s": "status"},
                ExpressionAttributeValues={":running": "RUNNING", ":queued": "QUEUED", ":t": now(),
                                           ":p": "waiting for Spark workers", ":h": socket.gethostname()},
            )
            return True
        except ClientError as exc:
            if exc.response["Error"]["Code"] == "ConditionalCheckFailedException":
                return False
            raise

    # ------------------------------------------------------------ Spark helpers

    def alive_workers(self):
        if LOCAL:
            return 1000
        try:
            with urllib.request.urlopen(MASTER_JSON, timeout=5) as resp:
                data = json.load(resp)
            alive = data.get("aliveworkers")
            if alive is None:
                alive = sum(1 for w in data.get("workers", []) if w.get("state") == "ALIVE")
            return int(alive)
        except Exception:
            return 0

    def wait_for_workers(self, job_id, needed, timeout=1200):
        start = time.time()
        while time.time() - start < timeout:
            alive = self.alive_workers()
            if alive >= needed:
                return True
            self.update(job_id, progress=f"waiting for Spark workers ({alive} of {needed} ready)")
            if self.status_of(job_id) == "CANCELLED":
                return False
            time.sleep(10)
        return False

    def spark_submit(self, job_id, script, args, workers, log_path, error_file):
        cmd = [SPARK_SUBMIT, "--master", SPARK_MASTER]
        if not LOCAL:
            cmd += ["--deploy-mode", "client",
                    "--conf", f"spark.cores.max={workers * CORES}",
                    "--conf", f"spark.executor.cores={CORES}",
                    "--conf", f"spark.executor.memory={EXECUTOR_MEMORY}",
                    "--conf", f"spark.driver.host={MASTER_IP}"]
        cmd += ["--driver-memory", DRIVER_MEMORY,
                "--py-files", os.path.join(CODE_DIR, "spark_jobs.zip"),
                os.path.join(CODE_DIR, "spark_jobs", script)] + args
        env = os.environ.copy()
        env["PYTHONPATH"] = CODE_DIR + os.pathsep + env.get("PYTHONPATH", "")
        env["CPDS_ERROR_FILE"] = error_file
        log("submit: " + " ".join(cmd))
        with open(log_path, "ab") as fh:
            fh.write(f"\n===== {now()} {' '.join(cmd)}\n".encode())
            fh.flush()
            proc = subprocess.Popen(cmd, stdout=fh, stderr=subprocess.STDOUT, env=env, start_new_session=True)
            start = time.time()
            while proc.poll() is None:
                time.sleep(5)
                if time.time() - self.last_beat > 30:
                    self.heartbeat(0)
                outcome = None
                if self.status_of(job_id) == "CANCELLED":
                    outcome = "cancelled"
                elif time.time() - start > JOB_TIMEOUT_HOURS * 3600:
                    outcome = "timeout"
                if outcome:
                    os.killpg(proc.pid, signal.SIGTERM)
                    try:
                        proc.wait(timeout=30)
                    except subprocess.TimeoutExpired:
                        os.killpg(proc.pid, signal.SIGKILL)
                    return outcome
            return proc.returncode

    def upload_log(self, log_path, output_prefix):
        try:
            bucket, key = s3_split(output_prefix.rstrip("/") + "/logs/driver.log")
            self.s3.upload_file(log_path, bucket, key, ExtraArgs={"ContentType": "text/plain"})
        except Exception as exc:
            log(f"could not upload the log: {exc}")

    @staticmethod
    def error_text(error_file, log_path):
        if os.path.exists(error_file):
            with open(error_file) as fh:
                return fh.read()[:1500]
        try:
            with open(log_path, errors="replace") as fh:
                lines = fh.readlines()[-400:]
            useful = [l.strip() for l in lines if ("Error" in l or "Exception" in l) and not l.strip().startswith("at ")]
            return (useful[-1] if useful else "".join(lines[-5:]))[:1500]
        except Exception:
            return "the Spark job failed (see the driver log)"

    def finish(self, job_id, outcome, error_file, log_path, extra=None):
        duration = time.time() - (self.claimed_at or time.time())
        fields = {"finished_at": now(), "duration_sec": float(duration)}
        fields.update(extra or {})
        if outcome == 0:
            current = ""
            try:
                current = self.table.get_item(Key={"job_id": job_id}).get("Item", {}).get("progress", "")
            except Exception:
                pass
            progress = current if str(current).startswith("finished, failed tasks") else "finished"
            fields.update(status="COMPLETED", progress=progress)
        elif outcome == "cancelled":
            fields.update(status="CANCELLED", progress="cancelled by the user")
        elif outcome == "timeout":
            fields.update(status="FAILED", progress="stopped", error=f"the job ran longer than {JOB_TIMEOUT_HOURS} hours")
        else:
            fields.update(status="FAILED", progress="failed", error=self.error_text(error_file, log_path))
        self.update(job_id, **fields)
        log(f"job {job_id}: {fields['status']}")

    # ------------------------------------------------------------ job types

    def paths(self, job_id):
        os.makedirs(WORK_DIR, exist_ok=True)
        return (os.path.join(WORK_DIR, f"{job_id}.json"), os.path.join(WORK_DIR, f"{job_id}.log"),
                os.path.join(WORK_DIR, f"{job_id}.error"))

    def run_analysis(self, job):
        job_id = job["job_id"]
        spec = json.loads(job["spec"])
        workers = int(job.get("workers", 2))
        spec_path, log_path, error_file = self.paths(job_id)
        with open(spec_path, "w") as fh:
            json.dump(spec, fh)
        if not self.wait_for_workers(job_id, workers):
            if self.status_of(job_id) == "CANCELLED":
                return self.finish(job_id, "cancelled", error_file, log_path)
            self.update(job_id, status="FAILED", finished_at=now(), progress="failed",
                        error="Spark workers did not become ready in time (check the EC2 vCPU quota)")
            return None
        self.update(job_id, progress="running on Spark")
        outcome = self.spark_submit(job_id, "job_main.py", ["--spec", spec_path], workers, log_path, error_file)
        self.upload_log(log_path, spec["output"])
        return self.finish(job_id, outcome, error_file, log_path)

    def read_runs(self, output, workers):
        bucket, key = s3_split(output.rstrip("/") + f"/bench/runs_w{workers}.json")
        try:
            return json.loads(self.s3.get_object(Bucket=bucket, Key=key)["Body"].read())
        except Exception:
            return []

    def run_benchmark(self, job):
        job_id = job["job_id"]
        spec = json.loads(job["spec"])
        counts = sorted({int(n) for n in spec.get("worker_counts", [1, 2, 4, 8])})
        spec_path, log_path, error_file = self.paths(job_id)
        with open(spec_path, "w") as fh:
            json.dump(spec, fh)
        if not self.wait_for_workers(job_id, max(counts)):
            if self.status_of(job_id) == "CANCELLED":
                return self.finish(job_id, "cancelled", error_file, log_path)
            self.update(job_id, status="FAILED", finished_at=now(), progress="failed",
                        error=f"only {self.alive_workers()} of {max(counts)} Spark workers became ready "
                              "(check the EC2 vCPU quota)")
            return None
        outcomes = {}
        for n in counts:
            self.update(job_id, progress=f"benchmark: starting the {n}-worker configuration")
            outcome = self.spark_submit(job_id, "benchmark.py", ["--spec", spec_path, "--workers", str(n)],
                                        n, log_path, error_file)
            outcomes[n] = outcome
            if outcome in ("cancelled", "timeout"):
                break
        runs = []
        for n in counts:
            runs += self.read_runs(spec["output"], n)
        table = aggregate(runs)
        bucket, key = s3_split(spec["output"].rstrip("/") + "/bench/summary.json")
        self.s3.put_object(Bucket=bucket, Key=key, ContentType="application/json",
                           Body=json.dumps({"job_id": job_id, "worker_counts": counts, "table": table,
                                            "runs": runs, "config": {k: spec.get(k) for k in
                                                                     ("tasks", "repeats", "partitions", "warmup_runs",
                                                                      "dataset", "prep")},
                                            "cluster": {"cores_per_worker": CORES,
                                                        "executor_memory": EXECUTOR_MEMORY,
                                                        "instance_type": os.environ.get("CPDS_NODE_TYPE")},
                                            "finished_at": now()}, indent=2, default=str).encode())
        self.s3.put_object(Bucket=bucket, Key=key.replace("summary.json", "summary.csv"),
                           ContentType="text/csv", Body=to_csv(table).encode())
        self.upload_log(log_path, spec["output"])
        failed = [n for n, o in outcomes.items() if o != 0]
        if "cancelled" in outcomes.values():
            return self.finish(job_id, "cancelled", error_file, log_path)
        if failed:
            with open(error_file, "w") as fh:
                fh.write(f"benchmark configurations that failed: {failed} workers. "
                         + self.error_text(error_file + ".x", log_path))
            return self.finish(job_id, 1, error_file, log_path)
        return self.finish(job_id, 0, error_file, log_path)

    def process(self, job):
        self.claimed_at = time.time()
        self.current_job = job["job_id"]
        log(f"job {job['job_id']} ({job.get('type', 'analysis')}) claimed")
        self.heartbeat(0)
        try:
            if job.get("type") == "benchmark":
                self.run_benchmark(job)
            else:
                self.run_analysis(job)
        except Exception as exc:
            traceback.print_exc()
            self.update(job["job_id"], status="FAILED", finished_at=now(), progress="failed",
                        error=f"runner error: {exc}"[:1000])
        finally:
            self.current_job = None

    # ------------------------------------------------------------ cluster life cycle

    def heartbeat(self, idle_seconds):
        body = {"master_ip": MASTER_IP, "alive_workers": self.alive_workers() if not LOCAL else None,
                "idle_seconds": int(idle_seconds), "idle_limit_seconds": int(IDLE_MINUTES * 60),
                "current_job": self.current_job, "runner_started_at":
                    datetime.fromtimestamp(self.started, timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
                "updated_at": now()}
        self.last_beat = time.time()
        try:
            self.s3.put_object(Bucket=BUCKET, Key="cluster/heartbeat.json", ContentType="application/json",
                               Body=json.dumps(body).encode())
        except Exception as exc:
            log(f"heartbeat failed: {exc}")

    def terminate_cluster(self, reason):
        if self.queued_jobs():
            return  # a job arrived at the last moment
        log(f"terminating the cluster: {reason}")
        if os.environ.get("CPDS_DRY_TERMINATE"):
            log("dry run, not terminating")
            sys.exit(0)
        try:
            self.s3.put_object(Bucket=BUCKET, Key="cluster/heartbeat.json", ContentType="application/json",
                               Body=json.dumps({"state": "terminating", "reason": reason, "updated_at": now()}).encode())
        except Exception:
            pass
        my_id = None
        try:
            my_id = imds("instance-id")
            resp = self.ec2.describe_instances(Filters=[
                {"Name": "tag:Project", "Values": [PROJECT]},
                {"Name": "tag:Component", "Values": ["cluster"]},
                {"Name": "instance-state-name", "Values": ["pending", "running", "stopping", "stopped"]},
            ])
            ids = [i["InstanceId"] for r in resp["Reservations"] for i in r["Instances"]]
            others = [i for i in ids if i != my_id]
            if others:
                self.ec2.terminate_instances(InstanceIds=others)
            self.ec2.terminate_instances(InstanceIds=[my_id])
        except Exception as exc:
            log(f"terminate through the API failed ({exc}); shutting down this node")
        subprocess.run(["shutdown", "-h", "now"], check=False)
        sys.exit(0)

    def run(self):
        os.makedirs(WORK_DIR, exist_ok=True)
        log(f"runner started (master {SPARK_MASTER}, idle limit {IDLE_MINUTES} min)")
        if not LOCAL:
            for _ in range(60):  # wait up to 5 minutes for the Spark master web endpoint
                try:
                    urllib.request.urlopen(MASTER_JSON, timeout=3)
                    break
                except Exception:
                    time.sleep(5)
        last_heartbeat = 0.0
        while True:
            try:
                queued = self.queued_jobs()
                if queued and self.claim(queued[0]):
                    self.process(queued[0])
                    self.last_activity = time.time()
                    if os.environ.get("CPDS_RUNNER_ONCE"):
                        return
                    continue
                idle = time.time() - self.last_activity
                if time.time() - last_heartbeat > 30:
                    self.heartbeat(idle)
                    last_heartbeat = time.time()
                if not LOCAL and idle > IDLE_MINUTES * 60:
                    self.terminate_cluster(f"idle for {int(idle / 60)} minutes")
                if not LOCAL and time.time() - self.started > MAX_CLUSTER_HOURS * 3600:
                    self.terminate_cluster(f"cluster reached the {MAX_CLUSTER_HOURS} hour limit")
            except SystemExit:
                raise
            except Exception:
                traceback.print_exc()
            time.sleep(POLL_SECONDS)


if __name__ == "__main__":
    Runner().run()
