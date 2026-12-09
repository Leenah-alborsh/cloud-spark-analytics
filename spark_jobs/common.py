"""Shared helpers for the Spark jobs: Spark session, dataset reading, result storage, progress."""
import csv
import io
import json
import os
import time
from contextlib import contextmanager
from datetime import date, datetime, timezone
from decimal import Decimal

from pyspark.sql import SparkSession, functions as F, types as T

from spark_jobs.naming import normalize_names

NUMERIC_TYPES = (T.ByteType, T.ShortType, T.IntegerType, T.LongType,
                 T.FloatType, T.DoubleType, T.DecimalType)
INTEGRAL_TYPES = (T.ByteType, T.ShortType, T.IntegerType, T.LongType)
TEMPORAL_TYPES = tuple(t for t in (T.TimestampType, T.DateType,
                                   getattr(T, "TimestampNTZType", None)) if t is not None)


def short_error(exc, limit=600):
    """One readable line for an exception (Java errors keep only the Java exception line)."""
    java = getattr(exc, "java_exception", None)
    if java is not None:
        try:
            return f"{type(exc).__name__}: {java.toString()}"[:limit]
        except Exception:
            pass
    text = str(exc).strip().splitlines()
    return f"{type(exc).__name__}: {text[0] if text else ''}"[:limit]


def utc_now():
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def build_spark(app_name, local=False, extra_conf=None):
    builder = SparkSession.builder.appName(app_name)
    if local:
        builder = builder.master(os.environ.get("CPDS_LOCAL_MASTER", "local[2]"))
        builder = builder.config("spark.ui.enabled", "false")
    conf = {
        "spark.sql.session.timeZone": "UTC",
        "spark.sql.files.maxPartitionBytes": "64m",
        "spark.sql.adaptive.enabled": "true",
        "spark.serializer": "org.apache.spark.serializer.KryoSerializer",
        # some parquet writers store nanosecond timestamps; read them as numbers and convert below
        "spark.sql.legacy.parquet.nanosAsLong": "true",
    }
    conf.update(extra_conf or {})
    for key, value in conf.items():
        builder = builder.config(key, value)
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark


def total_cores(spark):
    """Cores the application may use: spark.cores.max on a cluster, default parallelism locally."""
    try:
        value = int(spark.conf.get("spark.cores.max"))
        if value > 0:
            return value
    except Exception:
        pass
    return max(2, spark.sparkContext.defaultParallelism)


# ---------------------------------------------------------------- paths and storage

def to_spark_path(path):
    if path.startswith("s3://"):
        return "s3a://" + path[len("s3://"):]
    return path


def to_s3_path(path):
    if path.startswith("s3a://"):
        return "s3://" + path[len("s3a://"):]
    return path


def split_s3(path):
    rest = to_s3_path(path)[len("s3://"):]
    bucket, _, key = rest.partition("/")
    return bucket, key


def plain(value):
    """Make a value safe for CSV/JSON output."""
    if value is None:
        return None
    if isinstance(value, float):
        if value != value:  # NaN
            return None
        return round(value, 6)
    if isinstance(value, Decimal):
        return float(value)
    if isinstance(value, (datetime, date)):
        return value.isoformat()
    if isinstance(value, (list, tuple)):
        return " + ".join(str(plain(v)) for v in value)
    if hasattr(value, "toArray"):  # ml Vector
        return " ".join(f"{v:.4f}" for v in value.toArray())
    return value


class Storage:
    """Small result files go to S3 (boto3) on the cluster or to a local folder in tests.
    A Storage with base=None ignores every write (used by the benchmark)."""

    def __init__(self, base, region=None):
        self.enabled = base is not None
        self.base = (base or "").rstrip("/") + "/"
        self.is_s3 = self.base.startswith("s3://") or self.base.startswith("s3a://")
        self.region = region
        self._s3 = None
        self.files = []

    @property
    def s3(self):
        if self._s3 is None:
            import boto3
            self._s3 = boto3.client("s3", region_name=self.region)
        return self._s3

    def path(self, rel):
        return (to_s3_path(self.base) if self.is_s3 else self.base) + rel

    def spark_path(self, rel):
        return to_spark_path(self.path(rel))

    def write_bytes(self, rel, data, content_type="application/octet-stream"):
        if not self.enabled:
            return None
        full = self.path(rel)
        if self.is_s3:
            bucket, key = split_s3(full)
            self.s3.put_object(Bucket=bucket, Key=key, Body=data, ContentType=content_type)
        else:
            os.makedirs(os.path.dirname(full), exist_ok=True)
            with open(full, "wb") as fh:
                fh.write(data)
        self.files.append(full)
        return full

    def write_json(self, rel, obj):
        data = json.dumps(obj, indent=2, default=plain).encode("utf-8")
        return self.write_bytes(rel, data, "application/json")

    def write_rows_csv(self, rel, header, rows):
        buf = io.StringIO()
        writer = csv.writer(buf)
        writer.writerow(header)
        for row in rows:
            writer.writerow(["" if v is None else plain(v) for v in row])
        return self.write_bytes(rel, buf.getvalue().encode("utf-8"), "text/csv")

    def write_df_csv(self, rel, df, limit=None):
        """Collect a small DataFrame on the driver and save it as one CSV file."""
        if not self.enabled:
            return None
        if limit:
            df = df.limit(limit)
        rows = [list(r) for r in df.collect()]
        return self.write_rows_csv(rel, df.columns, rows)


# ---------------------------------------------------------------- progress and timing

class Progress:
    """Writes the current stage of a job to DynamoDB so the web app can show it."""

    def __init__(self, job_id, table_name=None, region=None):
        self.job_id = job_id
        self.table_name = table_name
        self.region = region
        self._table = None

    def update(self, stage):
        print(f"[progress] {utc_now()} {stage}", flush=True)
        if not self.table_name:
            return
        try:
            if self._table is None:
                import boto3
                self._table = boto3.resource("dynamodb", region_name=self.region).Table(self.table_name)
            self._table.update_item(
                Key={"job_id": self.job_id},
                UpdateExpression="SET progress = :p, progress_at = :t",
                ExpressionAttributeValues={":p": stage, ":t": utc_now()},
            )
        except Exception as exc:  # progress is best effort
            print(f"[progress] could not update DynamoDB: {exc}", flush=True)


class Timer:
    def __init__(self):
        self.seconds = {}

    @contextmanager
    def section(self, name):
        start = time.time()
        try:
            yield
        finally:
            self.seconds[name] = round(time.time() - start, 3)


# ---------------------------------------------------------------- reading datasets

def list_files(spark, path):
    """Return [(file_path, size_bytes)] for a file or every data file under a folder."""
    jvm = spark._jvm
    hconf = spark._jsc.hadoopConfiguration()
    hpath = jvm.org.apache.hadoop.fs.Path(path)
    fs = hpath.getFileSystem(hconf)
    if not fs.exists(hpath):
        raise FileNotFoundError(f"Dataset path not found: {path}")
    status = fs.getFileStatus(hpath)
    if status.isFile():
        return [(path, status.getLen())]
    out = []
    iterator = fs.listFiles(hpath, True)
    while iterator.hasNext():
        item = iterator.next()
        name = item.getPath().getName()
        if name.startswith("_") or name.startswith(".") or item.getLen() == 0:
            continue
        out.append((item.getPath().toString(), item.getLen()))
    if not out:
        raise FileNotFoundError(f"No data files under {path}")
    return sorted(out)


def normalize_columns(df):
    return df.toDF(*normalize_names(df.columns))


def _wider(a, b):
    if a == b:
        return a
    if isinstance(a, INTEGRAL_TYPES) and isinstance(b, INTEGRAL_TYPES):
        return T.LongType()
    if isinstance(a, NUMERIC_TYPES) and isinstance(b, NUMERIC_TYPES):
        return T.DoubleType()
    if isinstance(a, TEMPORAL_TYPES) and isinstance(b, TEMPORAL_TYPES):
        return T.TimestampType()
    return T.StringType()


TIME_NAME_HINTS = ("datetime", "time", "date", "_ts", "timestamp")


def _fix_nanosecond_timestamps(df):
    """Nanosecond timestamps arrive as long numbers (see nanosAsLong); turn them back into timestamps."""
    for field in df.schema.fields:
        if isinstance(field.dataType, T.LongType) and any(h in field.name for h in TIME_NAME_HINTS):
            sample = df.select(field.name).where(F.col(field.name).isNotNull()).limit(1).collect()
            if sample and abs(sample[0][0]) > 10 ** 17:
                df = df.withColumn(field.name, F.timestamp_seconds(F.col(field.name) / F.lit(1e9)))
    return df


def _read_parquet_files(spark, files):
    """Read parquet files one by one and union them with one common schema.
    Monthly open-data files sometimes store the same column with different types."""
    if len(files) == 1:
        return _fix_nanosecond_timestamps(normalize_columns(spark.read.parquet(files[0])))
    frames = [_fix_nanosecond_timestamps(normalize_columns(spark.read.parquet(f))) for f in files]
    target, order = {}, []
    for frame in frames:
        for field in frame.schema.fields:
            if field.name not in target:
                target[field.name] = field.dataType
                order.append(field.name)
            else:
                target[field.name] = _wider(target[field.name], field.dataType)
    result = None
    for frame in frames:
        cols = [
            (F.col(c).cast(target[c]) if c in frame.columns else F.lit(None).cast(target[c])).alias(c)
            for c in order
        ]
        part = frame.select(*cols)
        result = part if result is None else result.unionByName(part)
    return result


def _ntz_to_timestamp(df):
    """Use one timestamp type everywhere (the session time zone is UTC)."""
    ntz = getattr(T, "TimestampNTZType", None)
    if ntz is None:
        return df
    for field in df.schema.fields:
        if isinstance(field.dataType, ntz):
            df = df.withColumn(field.name, F.col(field.name).cast(T.TimestampType()))
    return df


def read_dataset(spark, dataset):
    """dataset = {"path": ..., "format": csv|json|parquet, "options": {...}}"""
    fmt = (dataset.get("format") or "csv").lower()
    path = to_spark_path(dataset["path"])
    options = dataset.get("options") or {}
    files = list_files(spark, path)
    size = sum(s for _, s in files)
    file_paths = [f for f, _ in files]
    if fmt == "csv":
        reader = (spark.read.option("header", True).option("inferSchema", True)
                  .option("mode", "PERMISSIVE").option("multiLine", bool(options.get("multiLine", False))))
        if options.get("sep"):
            reader = reader.option("sep", options["sep"])
        df = reader.csv(file_paths)
    elif fmt == "json":
        df = spark.read.option("multiLine", bool(options.get("multiLine", False))).json(file_paths)
    elif fmt == "parquet":
        df = _read_parquet_files(spark, file_paths)
    else:
        raise ValueError(f"Unsupported format: {fmt}")
    df = _ntz_to_timestamp(normalize_columns(df))
    return df, {"files": len(files), "size_bytes": size, "format": fmt}


def column_kind(df, name):
    data_type = df.schema[name].dataType
    if isinstance(data_type, NUMERIC_TYPES):
        return "numeric"
    if isinstance(data_type, TEMPORAL_TYPES):
        return "datetime"
    if isinstance(data_type, (T.StringType, T.BooleanType)):
        return "text"
    return "other"
