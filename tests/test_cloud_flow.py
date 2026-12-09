"""End-to-end test against a local mock of AWS (moto server):
web-app backend -> DynamoDB queue -> runner -> spark-submit (local Spark) -> results in S3."""
import os, subprocess, sys, time, zipfile

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
VENV_BIN = os.path.dirname(sys.executable)
ENDPOINT = os.environ.setdefault("AWS_ENDPOINT_URL", "http://127.0.0.1:5005")
os.environ.update(AWS_ACCESS_KEY_ID="test", AWS_SECRET_ACCESS_KEY="test", AWS_DEFAULT_REGION="us-east-2", AWS_REGION="us-east-2")
import boto3

REGION, BUCKET = "us-east-2", "cpds-data-test"
cfg_path = "/tmp/cpds-test.env"
with open(cfg_path, "w") as fh:
    fh.write(f"""CPDS_PROJECT=cpds
CPDS_REGION={REGION}
CPDS_BUCKET={BUCKET}
CPDS_JOBS_TABLE=cpds-jobs
CPDS_DATASETS_TABLE=cpds-datasets
CPDS_LAUNCH_TEMPLATE=cpds-cluster-node
CPDS_NODE_TYPE=m7i-flex.large
CPDS_SPARK_VERSION=3.5.10
CPDS_APP_PASSWORD=test-pass
CPDS_IDLE_MINUTES=15
""")
os.environ["CPDS_CONFIG"] = cfg_path

s3 = boto3.client("s3", region_name=REGION)
ddb = boto3.client("dynamodb", region_name=REGION)
ec2 = boto3.client("ec2", region_name=REGION)
s3.create_bucket(Bucket=BUCKET, CreateBucketConfiguration={"LocationConstraint": REGION})
for name, key in (("cpds-jobs", "job_id"), ("cpds-datasets", "dataset_id")):
    ddb.create_table(TableName=name, AttributeDefinitions=[{"AttributeName": key, "AttributeType": "S"}],
                     KeySchema=[{"AttributeName": key, "KeyType": "HASH"}],
                     ProvisionedThroughput={"ReadCapacityUnits": 5, "WriteCapacityUnits": 5})
ami = ec2.describe_images()["Images"][0]["ImageId"]
ec2.create_launch_template(LaunchTemplateName="cpds-cluster-node",
                           LaunchTemplateData={"ImageId": ami, "InstanceType": "m7i-flex.large"})

sys.path.insert(0, os.path.join(ROOT, "app"))
from backend import Backend
b = Backend()

# 1. upload a CSV through the backend and check the basic information
data = open(os.path.join(ROOT, "tests/data/sales.csv"), "rb").read()
item, info = b.upload_dataset("Sales sample", "sales.csv", data, "csv")
assert info["rows"] == 5000 and len(info["columns"]) == 6, info
print("upload ok:", item["dataset_id"], info["rows"], [c["name"] + ":" + c["kind"] for c in info["columns"]])

# parquet upload (footer + kinds)
pq_bytes = open(os.path.join(ROOT, "tests/data/taxi/yellow_tripdata_2024-01.parquet"), "rb").read()
item_pq, info_pq = b.upload_dataset("taxi one file", "yellow.parquet", pq_bytes, "parquet")
print("parquet upload ok:", info_pq["rows"], [c["name"] + ":" + c["kind"] for c in info_pq["columns"]][:4])

# dataset registered by a script (no columns stored) -> footer read through ranged GETs
for f in ("yellow_tripdata_2024-01.parquet", "yellow_tripdata_2024-02.parquet"):
    s3.upload_file(os.path.join(ROOT, "tests/data/taxi", f), BUCKET, f"datasets/nyc-taxi-full/{f}")
b.datasets.put_item(Item={"dataset_id": "nyc-taxi-full", "name": "taxi", "path": f"s3://{BUCKET}/datasets/nyc-taxi-full/",
                          "format": "parquet", "options": "{}", "preset": "nyc_taxi", "uploaded_at": "2026-01-01"})
cols = b.dataset_columns(b.get_dataset("nyc-taxi-full"))
assert b.get_dataset("nyc-taxi-full")["rows"] == 60100, b.get_dataset("nyc-taxi-full")
print("footer read ok:", len(cols), "columns, rows", b.get_dataset("nyc-taxi-full")["rows"])

# 2. a dataset whose file Spark can read locally (no S3A jars in the test environment)
local_ds = {"dataset_id": "local-sales", "name": "sales (local file)", "format": "csv", "options": "{}",
            "path": os.path.join(ROOT, "tests/data/sales.csv")}
prep = {"rename": {"unit_price": "price"}, "missing": {"strategy": "drop_rows", "columns": ["region"]},
        "drop_duplicates": True, "save_prepared": False}
tasks = [{"name": "supervised", "target": "revenue", "features": ["units", "price", "region"], "model": "linear"},
         {"name": "kmeans", "features": ["units", "price", "revenue"], "k": 3},
         {"name": "time_aggregation", "time_column": "order_date", "value_columns": ["revenue"]},
         {"name": "fpgrowth", "columns": ["region", "category"], "bucket_columns": ["revenue"]}]
job_id = b.create_job(local_ds, prep, tasks, 2)
res = b.ensure_cluster(2)
inst = b.cluster_instances()
assert len(inst) == 3 and {i["role"] for i in inst} == {"master", "worker"}, inst
print("cluster launch ok:", res, [(i["role"], i["state"]) for i in inst])

# 3. run the runner once (local Spark instead of the cluster)
with zipfile.ZipFile(os.path.join(ROOT, "spark_jobs.zip"), "w") as z:
    for f in os.listdir(os.path.join(ROOT, "spark_jobs")):
        if f.endswith(".py"):
            z.write(os.path.join(ROOT, "spark_jobs", f), f"spark_jobs/{f}")
env = dict(os.environ, CPDS_SPARK_MASTER="local[2]", CPDS_RUNNER_ONCE="1", CPDS_CODE_DIR=ROOT,
           CPDS_WORK_DIR="/tmp/cpds-test", CPDS_SPARK_SUBMIT=os.path.join(VENV_BIN, "spark-submit"),
           PYSPARK_PYTHON=sys.executable, PYSPARK_DRIVER_PYTHON=sys.executable, CPDS_DRIVER_MEMORY="1g")
start = time.time()
subprocess.run([sys.executable, os.path.join(ROOT, "runner/runner.py")], env=env, check=True, timeout=900,
               stdout=open("/tmp/runner1.log", "w"), stderr=subprocess.STDOUT)
job = b.get_job(job_id)
print("runner analysis:", job["status"], job.get("progress"), job.get("duration_sec"), job.get("error", ""))
assert job["status"] == "COMPLETED", job
summary = b.read_json(job["output_prefix"] + "summary.json")
print("summary tasks:", [(t["task"], t["status"]) for t in summary["tasks"]])
files = b.list_results(job["output_prefix"])
print("result files:", len(files), sorted(f["name"] for f in files)[:8], "...")
assert any(f["name"] == "logs/driver.log" for f in files)
print("presigned:", b.presign(files[0]["path"])[:60], "...")

# 4. benchmark job through the runner
bench_tasks = [{"name": "kmeans", "features": ["units", "price", "revenue"], "k": 3, "max_iter": 5}]
bench_id = b.create_job(local_ds, prep, bench_tasks, 2, "benchmark",
                        {"worker_counts": [1, 2], "repeats": 2, "warmup_runs": 1, "partitions": 4})
subprocess.run([sys.executable, os.path.join(ROOT, "runner/runner.py")], env=env, check=True, timeout=900,
               stdout=open("/tmp/runner2.log", "w"), stderr=subprocess.STDOUT)
bench = b.get_job(bench_id)
bs = b.read_json(bench["output_prefix"] + "bench/summary.json")
print("benchmark:", bench["status"], [(r["workers"], r["median_seconds"], r["speedup"], r["efficiency"]) for r in bs["table"]])
assert bench["status"] == "COMPLETED" and len(bs["table"]) == 2

# 5. cancel a queued job, stop the cluster, reconcile starts a cluster for a waiting job
cancel_id = b.create_job(local_ds, prep, tasks[:1], 1)
b.cancel_job(cancel_id)
assert b.get_job(cancel_id)["status"] == "CANCELLED"
stopped = b.stop_cluster()
print("stopped:", len(stopped), "instances")
waiting = b.create_job(local_ds, prep, tasks[:1], 1)
print("reconcile:", b.reconcile())
print("ALL CHECKS PASSED")
