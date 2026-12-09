"""AWS operations behind the web app: datasets (S3 + DynamoDB), jobs (DynamoDB),
results (S3) and the on-demand Spark cluster (EC2)."""
import io
import json
import os
import sys
import urllib.request
import uuid
from datetime import datetime, timezone
from decimal import Decimal

import boto3
from botocore.exceptions import ClientError

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(HERE)
if ROOT not in sys.path:
    sys.path.insert(0, ROOT)

from spark_jobs.naming import normalize_names  # noqa: E402


def load_config():
    cfg = {}
    path = os.environ.get("CPDS_CONFIG") or os.path.join(ROOT, "config", "cpds.env")
    if os.path.exists(path):
        with open(path) as fh:
            for line in fh:
                line = line.strip()
                if line and not line.startswith("#") and "=" in line:
                    key, value = line.split("=", 1)
                    cfg[key.strip()] = value.strip().strip('"').strip("'")
    cfg.update({k: v for k, v in os.environ.items() if k.startswith("CPDS_")})
    return cfg


def utc_now():
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def new_id(prefix):
    return f"{prefix}-{datetime.now(timezone.utc):%Y%m%d-%H%M%S}-{uuid.uuid4().hex[:4]}"


def plain(obj):
    """DynamoDB returns Decimal numbers; turn them into int/float recursively."""
    if isinstance(obj, list):
        return [plain(v) for v in obj]
    if isinstance(obj, dict):
        return {k: plain(v) for k, v in obj.items()}
    if isinstance(obj, Decimal):
        return int(obj) if obj == obj.to_integral_value() else float(obj)
    return obj


def s3_split(path):
    rest = path.replace("s3a://", "s3://", 1)[len("s3://"):]
    bucket, _, key = rest.partition("/")
    return bucket, key


class S3RangeFile(io.RawIOBase):
    """Read-only, seekable view of an S3 object using ranged GETs (enough for parquet footers)."""

    def __init__(self, s3, bucket, key, size):
        self.s3, self.bucket, self.key, self.size, self.pos = s3, bucket, key, size, 0

    def readable(self):
        return True

    def seekable(self):
        return True

    def tell(self):
        return self.pos

    def seek(self, offset, whence=0):
        base = {0: 0, 1: self.pos, 2: self.size}[whence]
        self.pos = max(0, min(self.size, base + offset))
        return self.pos

    def read(self, n=-1):
        if self.pos >= self.size:
            return b""
        end = self.size - 1 if n is None or n < 0 else min(self.size - 1, self.pos + n - 1)
        body = self.s3.get_object(Bucket=self.bucket, Key=self.key, Range=f"bytes={self.pos}-{end}")["Body"].read()
        self.pos += len(body)
        return body

    def readinto(self, buffer):
        data = self.read(len(buffer))
        buffer[:len(data)] = data
        return len(data)


# ------------------------------------------------------------------ inspecting files

def _kind_from_pandas(series):
    import pandas as pd
    if pd.api.types.is_bool_dtype(series):
        return "text"
    if pd.api.types.is_numeric_dtype(series):
        return "numeric"
    if pd.api.types.is_datetime64_any_dtype(series):
        return "datetime"
    sample = series.dropna().astype(str).head(50)
    if len(sample) and sample.str.contains(r"\d{4}-\d{2}-\d{2}|\d{1,2}/\d{1,2}/\d{2,4}", regex=True).mean() > 0.8:
        parsed = pd.to_datetime(sample, errors="coerce", format="mixed")
        if parsed.notna().mean() > 0.8:
            return "datetime"
    return "text"


def _kind_from_arrow(arrow_type):
    import pyarrow as pa
    if pa.types.is_integer(arrow_type) or pa.types.is_floating(arrow_type) or pa.types.is_decimal(arrow_type):
        return "numeric"
    if pa.types.is_timestamp(arrow_type) or pa.types.is_date(arrow_type):
        return "datetime"
    if pa.types.is_string(arrow_type) or pa.types.is_large_string(arrow_type) or pa.types.is_boolean(arrow_type):
        return "text"
    return "other"


def inspect_upload(data, fmt):
    """Basic information about an uploaded file, computed on the web server right after upload."""
    import pandas as pd
    info = {"size_bytes": len(data), "format": fmt, "options": {}}
    if fmt == "csv":
        preview = pd.read_csv(io.BytesIO(data), nrows=500)
        lines = data.count(b"\n") + (0 if data.endswith(b"\n") else 1)
        info["rows"] = max(0, lines - 1)
        kinds = [_kind_from_pandas(preview[c]) for c in preview.columns]
    elif fmt == "json":
        if data.lstrip()[:1] == b"[":
            full = pd.read_json(io.BytesIO(data))
            info["rows"] = len(full)
            preview = full.head(500)
            info["options"]["multiLine"] = True
        else:
            preview = pd.read_json(io.BytesIO(data), lines=True, nrows=500)
            info["rows"] = sum(1 for line in data.splitlines() if line.strip())
        kinds = [_kind_from_pandas(preview[c]) for c in preview.columns]
    elif fmt == "parquet":
        import pyarrow.parquet as pq
        pf = pq.ParquetFile(io.BytesIO(data))
        info["rows"] = pf.metadata.num_rows
        preview = next(pf.iter_batches(batch_size=500)).to_pandas()
        kinds = [_kind_from_arrow(f.type) for f in pf.schema_arrow]
    else:
        raise ValueError("Only CSV, JSON and Parquet files are supported")
    names = normalize_names(preview.columns)
    info["columns"] = [{"original": str(o), "name": n, "kind": k} for o, n, k in zip(preview.columns, names, kinds)]
    info["preview"] = preview
    return info


# ------------------------------------------------------------------ backend

class Backend:
    def __init__(self, cfg=None):
        self.cfg = cfg or load_config()
        self.region = self.cfg.get("CPDS_REGION", "us-east-2")
        self.bucket = self.cfg["CPDS_BUCKET"]
        self.project = self.cfg.get("CPDS_PROJECT", "cpds")
        session = boto3.session.Session(region_name=self.region)
        self.s3 = session.client("s3")
        self.ec2 = session.client("ec2")
        dynamodb = session.resource("dynamodb")
        self.jobs = dynamodb.Table(self.cfg["CPDS_JOBS_TABLE"])
        self.datasets = dynamodb.Table(self.cfg["CPDS_DATASETS_TABLE"])

    # -------------------------------------------------------------- datasets

    def upload_dataset(self, name, filename, data, fmt):
        info = inspect_upload(data, fmt)
        dataset_id = new_id("ds")
        key = f"datasets/{dataset_id}/{os.path.basename(filename)}"
        self.s3.put_object(Bucket=self.bucket, Key=key, Body=data)
        item = {
            "dataset_id": dataset_id, "name": name or filename, "path": f"s3://{self.bucket}/{key}",
            "format": fmt, "options": json.dumps(info["options"]), "size_bytes": info["size_bytes"],
            "rows": info["rows"], "files": 1, "columns": json.dumps(info["columns"]),
            "preset": "", "source": f"uploaded file {filename}", "uploaded_at": utc_now(),
        }
        self.datasets.put_item(Item=item)
        return plain(item), info

    def list_datasets(self):
        items = self._scan(self.datasets)
        return sorted((plain(i) for i in items), key=lambda d: d.get("uploaded_at", ""), reverse=True)

    def get_dataset(self, dataset_id):
        return plain(self.datasets.get_item(Key={"dataset_id": dataset_id}).get("Item"))

    def dataset_columns(self, dataset):
        """Columns of a dataset; for datasets registered by a script, read the parquet footers once."""
        if dataset.get("columns"):
            return json.loads(dataset["columns"])
        if dataset.get("format") != "parquet":
            return []
        import pyarrow.parquet as pq
        bucket, prefix = s3_split(dataset["path"])
        objects = [o for o in self._list(bucket, prefix) if o["Key"].endswith(".parquet")]
        if not objects:
            return []
        rows, columns = 0, None
        for obj in objects:
            pf = pq.ParquetFile(S3RangeFile(self.s3, bucket, obj["Key"], obj["Size"]))
            rows += pf.metadata.num_rows
            if columns is None:
                schema = pf.schema_arrow
                names = normalize_names(schema.names)
                columns = [{"original": f.name, "name": n, "kind": _kind_from_arrow(f.type)}
                           for f, n in zip(schema, names)]
        self.datasets.update_item(Key={"dataset_id": dataset["dataset_id"]},
                                  UpdateExpression="SET #c = :c, #r = :r",
                                  ExpressionAttributeNames={"#c": "columns", "#r": "rows"},
                                  ExpressionAttributeValues={":c": json.dumps(columns), ":r": rows})
        dataset["rows"] = rows
        dataset["columns"] = json.dumps(columns)
        return columns

    def delete_dataset(self, dataset):
        bucket, key = s3_split(dataset["path"])
        if dataset["dataset_id"].startswith("ds-"):
            for obj in self._list(bucket, f"datasets/{dataset['dataset_id']}/"):
                self.s3.delete_object(Bucket=bucket, Key=obj["Key"])
        self.datasets.delete_item(Key={"dataset_id": dataset["dataset_id"]})

    # -------------------------------------------------------------- jobs

    def create_job(self, dataset, prep, tasks, workers, job_type="analysis", extra_spec=None):
        job_id = new_id("bench" if job_type == "benchmark" else "job")
        output = f"s3://{self.bucket}/results/{job_id}/"
        spec = {
            "job_id": job_id,
            "dataset": {"path": dataset["path"], "format": dataset["format"],
                        "options": json.loads(dataset.get("options") or "{}")},
            "prep": prep, "tasks": tasks, "output": output,
            "aws": {"region": self.region, "jobs_table": self.cfg["CPDS_JOBS_TABLE"]},
        }
        spec.update(extra_spec or {})
        item = {
            "job_id": job_id, "type": job_type, "status": "QUEUED", "progress": "queued",
            "dataset_id": dataset["dataset_id"], "dataset_name": dataset.get("name", ""),
            "task_names": ", ".join(t["name"] for t in tasks), "workers": int(workers),
            "created_at": utc_now(), "output_prefix": output, "spec": json.dumps(spec),
        }
        self.jobs.put_item(Item=item)
        return job_id

    def list_jobs(self):
        return sorted((plain(i) for i in self._scan(self.jobs)), key=lambda j: j.get("created_at", ""), reverse=True)

    def get_job(self, job_id):
        return plain(self.jobs.get_item(Key={"job_id": job_id}, ConsistentRead=True).get("Item"))

    def set_job(self, job_id, **fields):
        names = {f"#k{i}": k for i, k in enumerate(fields)}
        values = {f":v{i}": v for i, v in enumerate(fields.values())}
        expr = "SET " + ", ".join(f"#k{i} = :v{i}" for i in range(len(fields)))
        self.jobs.update_item(Key={"job_id": job_id}, UpdateExpression=expr,
                              ExpressionAttributeNames=names, ExpressionAttributeValues=values)

    def cancel_job(self, job_id):
        job = self.get_job(job_id)
        if job and job["status"] in ("QUEUED", "RUNNING"):
            fields = {"status": "CANCELLED", "progress": "cancelled by the user"}
            if job["status"] == "QUEUED":
                fields["finished_at"] = utc_now()
            self.set_job(job_id, **fields)

    def reconcile(self):
        """Keep jobs and the cluster consistent: fail jobs whose cluster disappeared and
        start a cluster when jobs are waiting and none is running."""
        jobs = self.list_jobs()
        instances = self.cluster_instances()
        masters = [i for i in instances if i["role"] == "master" and i["state"] in ("pending", "running")]
        actions = []
        if not masters:
            for job in jobs:
                if job["status"] == "RUNNING":
                    self.set_job(job["job_id"], status="FAILED", finished_at=utc_now(), progress="failed",
                                 error="the cluster stopped before the job finished")
                    actions.append(f"marked {job['job_id']} as failed")
            queued = [j for j in jobs if j["status"] == "QUEUED"]
            if queued:
                result = self.ensure_cluster(max(int(j.get("workers", 1)) for j in queued))
                actions.append(f"started a cluster for {len(queued)} queued job(s): {result['launched']}")
        return actions

    # -------------------------------------------------------------- results

    def read_bytes(self, path, max_bytes=None):
        bucket, key = s3_split(path)
        kwargs = {"Bucket": bucket, "Key": key}
        if max_bytes:
            head = self.s3.head_object(Bucket=bucket, Key=key)
            size = head["ContentLength"]
            if size > max_bytes:
                kwargs["Range"] = f"bytes={size - max_bytes}-{size - 1}"
        try:
            return self.s3.get_object(**kwargs)["Body"].read()
        except ClientError as exc:
            if exc.response["Error"]["Code"] in ("NoSuchKey", "404"):
                return None
            raise

    def read_json(self, path):
        try:
            data = self.read_bytes(path)
        except ClientError:
            return None
        return json.loads(data) if data else None

    def read_csv(self, path):
        import pandas as pd
        try:
            data = self.read_bytes(path)
        except ClientError:
            return None
        return pd.read_csv(io.BytesIO(data)) if data else None

    def list_results(self, prefix):
        bucket, key = s3_split(prefix)
        return [{"path": f"s3://{bucket}/{o['Key']}", "name": o["Key"][len(key):], "size": o["Size"]}
                for o in self._list(bucket, key)]

    def presign(self, path, expires=6 * 3600):
        bucket, key = s3_split(path)
        return self.s3.generate_presigned_url("get_object", Params={"Bucket": bucket, "Key": key},
                                              ExpiresIn=expires)

    # -------------------------------------------------------------- cluster

    def cluster_instances(self):
        resp = self.ec2.describe_instances(Filters=[
            {"Name": "tag:Project", "Values": [self.project]},
            {"Name": "tag:Component", "Values": ["cluster"]},
            {"Name": "instance-state-name", "Values": ["pending", "running", "stopping", "shutting-down"]},
        ])
        out = []
        for reservation in resp.get("Reservations", []):
            for inst in reservation["Instances"]:
                tags = {t["Key"]: t["Value"] for t in inst.get("Tags", [])}
                out.append({
                    "id": inst["InstanceId"], "role": tags.get("Role", "?"), "state": inst["State"]["Name"],
                    "type": inst.get("InstanceType"), "private_ip": inst.get("PrivateIpAddress"),
                    "public_ip": inst.get("PublicIpAddress"), "master_ip": tags.get("MasterIp"),
                    "launched": inst["LaunchTime"].strftime("%Y-%m-%d %H:%M UTC") if inst.get("LaunchTime") else "",
                })
        return sorted(out, key=lambda i: (i["role"] != "master", i["launched"]))

    def _user_data(self, role, master_ip):
        with open(os.path.join(ROOT, "infra", "node_userdata.sh")) as fh:
            text = fh.read()
        values = {"__ROLE__": role, "__MASTER_IP__": master_ip or "", "__BUCKET__": self.bucket,
                  "__REGION__": self.region, "__SPARK_VERSION__": self.cfg.get("CPDS_SPARK_VERSION", "3.5.10"),
                  "__NODE_TYPE__": self.cfg.get("CPDS_NODE_TYPE", "m7i-flex.large")}
        for key, value in values.items():
            text = text.replace(key, value)
        return text

    def _launch(self, role, master_ip, count):
        params = dict(
            LaunchTemplate={"LaunchTemplateName": self.cfg["CPDS_LAUNCH_TEMPLATE"], "Version": "$Default"},
            MinCount=count, MaxCount=count, UserData=self._user_data(role, master_ip),
            TagSpecifications=[{"ResourceType": "instance", "Tags": [
                {"Key": "Project", "Value": self.project}, {"Key": "Component", "Value": "cluster"},
                {"Key": "Role", "Value": role}, {"Key": "Name", "Value": f"{self.project}-spark-{role}"},
                {"Key": "MasterIp", "Value": master_ip or "self"}]}],
        )
        try:
            resp = self.ec2.run_instances(**params)
        except ClientError as exc:
            # not enough vCPU quota or capacity for all of them: start as many as possible
            if count > 1 and exc.response["Error"]["Code"] in (
                    "VcpuLimitExceeded", "InstanceLimitExceeded", "InsufficientInstanceCapacity"):
                params["MinCount"] = 1
                resp = self.ec2.run_instances(**params)
            else:
                raise
        return [{"id": i["InstanceId"], "private_ip": i.get("PrivateIpAddress")} for i in resp["Instances"]]

    def ensure_cluster(self, workers):
        """Start the master if needed and make sure it has at least `workers` workers."""
        running = [i for i in self.cluster_instances() if i["state"] in ("pending", "running")]
        masters = [i for i in running if i["role"] == "master"]
        launched = []
        if masters:
            master_ip = masters[0]["private_ip"]
        else:
            master = self._launch("master", "", 1)[0]
            master_ip = master["private_ip"]
            launched.append("1 master")
        current = [i for i in running if i["role"] == "worker" and i.get("master_ip") == master_ip]
        missing = int(workers) - len(current)
        if missing > 0:
            started = self._launch("worker", master_ip, missing)
            launched.append(f"{len(started)} worker(s)")
            if len(started) < missing:
                launched.append(f"only {len(started)} of {missing} workers could start (EC2 quota)")
        return {"master_ip": master_ip, "launched": launched}

    def stop_cluster(self):
        ids = [i["id"] for i in self.cluster_instances() if i["state"] in ("pending", "running", "stopping")]
        if ids:
            self.ec2.terminate_instances(InstanceIds=ids)
        for job in self.list_jobs():
            if job["status"] == "RUNNING":
                self.set_job(job["job_id"], status="FAILED", finished_at=utc_now(), progress="failed",
                             error="the cluster was stopped from the web app")
        return ids

    def master_status(self, master_private_ip):
        """Spark master JSON (reachable from the web server inside the VPC)."""
        try:
            with urllib.request.urlopen(f"http://{master_private_ip}:8080/json/", timeout=3) as resp:
                return json.load(resp)
        except Exception:
            return None

    def heartbeat(self):
        return self.read_json(f"s3://{self.bucket}/cluster/heartbeat.json")

    # -------------------------------------------------------------- helpers

    @staticmethod
    def _scan(table):
        items, kwargs = [], {}
        while True:
            resp = table.scan(**kwargs)
            items += resp.get("Items", [])
            if "LastEvaluatedKey" not in resp:
                return items
            kwargs["ExclusiveStartKey"] = resp["LastEvaluatedKey"]

    def _list(self, bucket, prefix):
        paginator = self.s3.get_paginator("list_objects_v2")
        out = []
        for page in paginator.paginate(Bucket=bucket, Prefix=prefix):
            out += page.get("Contents", [])
        return out
