#!/bin/bash
# Bootstrap of a Spark cluster node (master or worker) on Amazon Linux 2023.
# The web app fills in the __PLACEHOLDERS__ when it launches the instance.
set -euxo pipefail
exec > >(tee -a /var/log/cpds-bootstrap.log) 2>&1

ROLE="__ROLE__"
MASTER_IP="__MASTER_IP__"
BUCKET="__BUCKET__"
REGION="__REGION__"
SPARK_VERSION="__SPARK_VERSION__"
NODE_TYPE="__NODE_TYPE__"

TOKEN=$(curl -sX PUT "http://169.254.169.254/latest/api/token" -H "X-aws-ec2-metadata-token-ttl-seconds: 300")
MY_IP=$(curl -s -H "X-aws-ec2-metadata-token: $TOKEN" http://169.254.169.254/latest/meta-data/local-ipv4)
if [ "$ROLE" = "master" ]; then MASTER_IP="$MY_IP"; fi

# Java 17 + Python 3.11 + PySpark (the pip package ships Spark itself)
dnf install -y java-17-amazon-corretto-headless python3.11 python3.11-pip
python3.11 -m pip install --quiet "pyspark==${SPARK_VERSION}" "numpy==2.4.6" "boto3==1.44.20"
SPARK_HOME=$(python3.11 -c "import pyspark, os; print(os.path.dirname(pyspark.__file__))")

# S3A connector jars (staged in the bucket by infra/setup.sh)
aws s3 cp "s3://${BUCKET}/artifacts/hadoop-aws.jar" "${SPARK_HOME}/jars/" --region "$REGION"
aws s3 cp "s3://${BUCKET}/artifacts/aws-java-sdk-bundle.jar" "${SPARK_HOME}/jars/" --region "$REGION"

# Project code (Spark jobs + runner)
mkdir -p /opt/cpds
aws s3 sync "s3://${BUCKET}/code/" /opt/cpds/ --region "$REGION" --only-show-errors

JAVA_HOME=$(dirname "$(dirname "$(readlink -f "$(command -v java)")")")
CONF_DIR=/opt/cpds-spark-conf
# Spark shuffle and spill files go to the EBS disk, not /tmp: on Amazon Linux 2023 /tmp is a tmpfs
# held in RAM (up to half of the memory), which a single worker can fill with shuffle data.
SPARK_DISK=/var/lib/cpds-spark
mkdir -p "$CONF_DIR" "$SPARK_DISK/work" "$SPARK_DISK/local" /tmp/cpds

cat > "$CONF_DIR/spark-env.sh" <<EOF
export JAVA_HOME=${JAVA_HOME}
export PYSPARK_PYTHON=python3.11
export PYSPARK_DRIVER_PYTHON=python3.11
export SPARK_LOCAL_IP=${MY_IP}
export SPARK_LOCAL_DIRS=${SPARK_DISK}/local
EOF

cat > "$CONF_DIR/spark-defaults.conf" <<EOF
spark.hadoop.fs.s3a.endpoint            s3.${REGION}.amazonaws.com
spark.hadoop.fs.s3a.fast.upload         true
spark.sql.session.timeZone              UTC
spark.sql.files.maxPartitionBytes       64m
spark.serializer                        org.apache.spark.serializer.KryoSerializer
spark.sql.legacy.parquet.nanosAsLong    true
EOF

cat > /etc/cpds-node.env <<EOF
CPDS_ROLE=${ROLE}
CPDS_MASTER_IP=${MASTER_IP}
CPDS_MY_IP=${MY_IP}
CPDS_BUCKET=${BUCKET}
CPDS_REGION=${REGION}
CPDS_NODE_TYPE=${NODE_TYPE}
SPARK_HOME=${SPARK_HOME}
SPARK_CONF_DIR=${CONF_DIR}
JAVA_HOME=${JAVA_HOME}
PYSPARK_PYTHON=python3.11
PYSPARK_DRIVER_PYTHON=python3.11
CPDS_SPARK_SUBMIT=${SPARK_HOME}/bin/spark-submit
EOF

if [ "$ROLE" = "master" ]; then
  cat > /etc/systemd/system/spark-master.service <<EOF
[Unit]
Description=Spark standalone master
After=network-online.target
[Service]
EnvironmentFile=/etc/cpds-node.env
ExecStart=${SPARK_HOME}/bin/spark-class org.apache.spark.deploy.master.Master --host ${MY_IP} --port 7077 --webui-port 8080
Restart=on-failure
[Install]
WantedBy=multi-user.target
EOF
  cat > /etc/systemd/system/cpds-runner.service <<EOF
[Unit]
Description=CPDS job runner
After=spark-master.service
[Service]
EnvironmentFile=/etc/cpds-node.env
WorkingDirectory=/opt/cpds
ExecStart=/usr/bin/python3.11 /opt/cpds/runner/runner.py
Restart=always
RestartSec=10
[Install]
WantedBy=multi-user.target
EOF
  systemctl daemon-reload
  systemctl enable --now spark-master.service cpds-runner.service
else
  # wait until the master accepts connections (up to 15 minutes)
  for _ in $(seq 1 90); do
    if timeout 3 bash -c "</dev/tcp/${MASTER_IP}/7077" 2>/dev/null; then break; fi
    sleep 10
  done
  cat > /etc/systemd/system/spark-worker.service <<EOF
[Unit]
Description=Spark standalone worker
After=network-online.target
[Service]
EnvironmentFile=/etc/cpds-node.env
ExecStart=${SPARK_HOME}/bin/spark-class org.apache.spark.deploy.worker.Worker --host ${MY_IP} --cores 2 --memory 6g --work-dir ${SPARK_DISK}/work spark://${MASTER_IP}:7077
Restart=always
RestartSec=10
[Install]
WantedBy=multi-user.target
EOF
  cat > /etc/systemd/system/cpds-watchdog.service <<EOF
[Unit]
Description=Shut this worker down when the Spark master is gone
[Service]
ExecStart=/bin/bash /opt/cpds/runner/worker_watchdog.sh ${MASTER_IP}
Restart=always
[Install]
WantedBy=multi-user.target
EOF
  systemctl daemon-reload
  systemctl enable --now spark-worker.service cpds-watchdog.service
fi
echo "cpds bootstrap finished: role=${ROLE}"
