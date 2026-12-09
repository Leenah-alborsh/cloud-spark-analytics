#!/usr/bin/env bash
# Publishes code changes: uploads the code to S3 and restarts the web server.
# A Spark cluster that is already running keeps the old code until it stops by itself.
set -euo pipefail
cd "$(dirname "$0")/.."
bash infra/package_code.sh
source config/cpds.env
UI_ID=$(aws ec2 describe-instances --region "$CPDS_REGION" \
  --filters Name=tag:Project,Values="$CPDS_PROJECT" Name=tag:Component,Values=ui Name=instance-state-name,Values=running \
  --query 'Reservations[0].Instances[0].InstanceId' --output text)
aws ec2 reboot-instances --region "$CPDS_REGION" --instance-ids "$UI_ID"
echo "Web server ${UI_ID} is restarting; the new version is live in about a minute."
