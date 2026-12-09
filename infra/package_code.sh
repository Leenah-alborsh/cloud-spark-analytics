#!/usr/bin/env bash
# Builds spark_jobs.zip and uploads the project code to s3://<bucket>/code/.
set -euo pipefail
cd "$(dirname "$0")/.."
source config/cpds.env
python3 - <<'PY'
import os, zipfile
with zipfile.ZipFile("spark_jobs.zip", "w", zipfile.ZIP_DEFLATED) as z:
    for root, _, files in os.walk("spark_jobs"):
        for name in files:
            if name.endswith(".py"):
                z.write(os.path.join(root, name))
PY
aws s3 sync . "s3://${CPDS_BUCKET}/code/" --region "$CPDS_REGION" --delete --only-show-errors \
  --exclude "*" --include "app/*" --include "spark_jobs/*" --include "runner/*" --include "infra/*" \
  --include "config/cpds.env" --include "spark_jobs.zip" --exclude "*__pycache__*"
echo "code uploaded to s3://${CPDS_BUCKET}/code/"
