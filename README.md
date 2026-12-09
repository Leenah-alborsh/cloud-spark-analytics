# Cloud Spark Analytics

**Cloud-Based Parallel Data Processing Service** for the course Cloud and Distributed Systems (SICT 4313),
Faculty of Information Technology, The Islamic University of Gaza.

Users upload a dataset (CSV, JSON or Parquet), inspect it, choose data-preparation operations and
analytics / machine-learning tasks, and run them on an **Apache Spark** cluster in **AWS**. Inputs and
outputs are stored in **Amazon S3**, jobs and their history in **Amazon DynamoDB**, and the Spark
cluster runs on **Amazon EC2**. The cluster starts when a job is submitted and terminates itself after
15 idle minutes, so it only costs money while it works.

## Architecture

```mermaid
flowchart LR
  U[User's browser] -->|HTTP + password| W["Web app (Streamlit)<br/>EC2 t3.micro, fixed IP"]
  W -->|upload / download| S3[("Amazon S3<br/>datasets, results, code")]
  W -->|datasets + job records| D[("Amazon DynamoDB<br/>cpds-jobs, cpds-datasets")]
  W -->|start / stop machines| LT[EC2 launch template]
  LT --> C
  subgraph C["Spark standalone cluster on EC2 (m7i-flex.large, 2 vCPU / 8 GB each)"]
    M["Master node<br/>Spark master + job runner + driver"] --- W1[Worker 1]
    M --- W2[Worker 2]
    M --- WN[Worker n]
  end
  M -->|take queued job, write status| D
  M -->|read input, write output via S3A| S3
  W1 & W2 & WN -->|read partitions in parallel| S3
```

Job life cycle: the web app writes a `QUEUED` job to DynamoDB and starts the cluster if needed → the
runner on the master claims it (`RUNNING`), waits until enough workers are alive and runs
`spark-submit` → the Spark job reads the data from S3, measures it, prepares it, runs the tasks and
writes every output to `s3://<bucket>/results/<job-id>/` → the runner uploads the driver log and marks
the job `COMPLETED` or `FAILED` (with the error message) → after 15 idle minutes the runner terminates
the workers and the master.

## How the requirements are covered

| Requirement | Implementation |
|---|---|
| 2.1 Upload CSV / JSON / Parquet and show basic information | *Datasets* page; `app/backend.py` (`inspect_upload`): rows, columns, types, size, preview |
| 2.2 Cloud storage and Spark jobs that read from it | S3 bucket; `runner/runner.py` submits `spark_jobs/job_main.py`, which reads through S3A |
| 2.3 Job status, times, errors and history | DynamoDB table `cpds-jobs`; *Jobs & cluster* page (refreshes every 10 s) |
| 2.4 At least 5 measures and 2 operations, computed with Spark | `spark_jobs/dataprep.py`: rows, columns, column types, missing values (count and %), distinct values, min / max / mean / std / median, duplicate rows, size in bytes; operations: rename, missing values (drop / mean / median / value), filters, remove duplicates, sample, NYC-taxi cleaning rules |
| 2.5 At least 4 Spark tasks (1 supervised, 1 unsupervised, 2 more) | `spark_jobs/analytics.py`: supervised (random forest / linear / GBT, regression or classification, Spark MLlib), K-Means, time-based aggregation, FP-Growth association rules, plus correlation analysis. A task that does not fit the dataset is skipped or replaced with the reason saved |
| 3 Performance with 1, 2, 4, 8 workers, 3 runs each, speedup and efficiency | `spark_jobs/benchmark.py`, `spark_jobs/bench_report.py`; *Performance* page (table + charts + CSV) |
| 4 User interface | `app/streamlit_app.py`: upload, choose operations, submit, monitor, view results, download |
| 5 Spark runs in the cloud | Spark standalone cluster on EC2 instances in the AWS account |

## Deploy on AWS

Everything is created by scripts from **AWS CloudShell** (the terminal icon at the top of the AWS
console), in one region. This deployment uses **Europe (Frankfurt), eu-central-1**.

1. Open CloudShell with the console set to Frankfurt.
2. Bring the code in: either `git clone <repository-url>` or *Actions → Upload file* (the project zip), then
   `unzip cloud-spark-analytics.zip`.
3. Create everything (bucket, tables, roles, security groups, launch template, web server):
   ```bash
   cd cloud-spark-analytics
   bash infra/setup.sh
   ```
   At the end it prints the web-app address and its password.
4. Load the NYC taxi data (6 months of 2024 by default) and register it in the app:
   ```bash
   bash infra/load_dataset.sh
   ```
5. After 3 to 5 minutes, open the printed address and sign in.

Before the 8-worker experiment, the EC2 quota *Running On-Demand Standard instances* must allow
at least 20 vCPUs for this project (web server 2 + master 2 + 8 workers × 2) plus any other
instances already running in the account. Normal jobs need 2 to 4 workers.

Other scripts: `infra/deploy_code.sh` publishes code changes; `infra/teardown.sh` deletes everything.

## Using the web app

1. **Datasets**: upload a file (up to 200 MB) to see its basic information, or use the NYC taxi datasets.
2. **New job**: pick the dataset, the preparation operations (or the NYC-taxi preset), the tasks and
   their parameters, and the number of workers; then *Submit the job*.
3. **Jobs & cluster**: status (queued, running, completed, failed, cancelled), progress, start and end
   time, duration, errors and the driver log; start or stop the cluster.
4. **Results**: measures before and after preparation, the preparation steps, a tab per task with tables
   and charts, and download links for every output (CSV, JSON, Parquet).
5. **Performance**: run the cluster-size experiment and read the speedup / efficiency table and charts.

The first job after the cluster has stopped waits 2 to 4 minutes for the machines to start.

## Performance evaluation

The benchmark job keeps 8 workers alive and runs, for each size *n* in 1, 2, 4, 8, a separate Spark
application limited to *n* executors of 2 cores (`spark.cores.max = 2n`, one executor per worker
machine), so each configuration really uses *n* machines. For each task it does one warm-up run (not
counted) and 3 timed runs of the whole pipeline (read from S3 → prepare → train / evaluate), with the
same data, the same parameters and the same number of partitions. The table uses the median time:

* Speedup = T1 / Tn
* Efficiency = Speedup / n

## Cost control

* The cluster only exists while jobs run; it terminates after 15 idle minutes (and after 6 hours at most).
  Workers also shut themselves down if the master disappears.
* The web server is a small t3.micro instance (with 2 GB swap) in standard CPU-credit mode.
* All resources carry the tag `Project=cpds`, so their cost can be followed in AWS Billing.
* The web app is protected by a password, so strangers cannot start the cluster.

## Project layout

```
app/              Streamlit web app (streamlit_app.py) and AWS backend (backend.py)
spark_jobs/       PySpark code: job_main.py, dataprep.py, analytics.py, benchmark.py, bench_report.py
runner/           job runner on the Spark master, worker watchdog
infra/            setup, data loading, deploy and teardown scripts, EC2 bootstrap scripts
config/           cpds.env is generated by setup.sh (not committed: it holds the app password)
tests/            synthetic data generator and local tests (Spark, mocked AWS, UI)
```

## Local tests

```bash
python -m venv .venv && . .venv/bin/activate          # Python 3.11, Java 17+
pip install pyspark==3.5.10 numpy pandas pyarrow boto3 "moto[server]" streamlit
python tests/make_sample_data.py tests/data
moto_server -p 5005 &                                   # mocked S3, DynamoDB, EC2
python tests/test_cloud_flow.py                         # backend -> runner -> Spark -> results
python tests/test_ui.py                                 # renders every page of the web app
```

## Data source

NYC Taxi and Limousine Commission (TLC), *TLC Trip Record Data*, yellow taxi trip records 2024,
https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page
