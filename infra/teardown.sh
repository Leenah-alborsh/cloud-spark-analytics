#!/usr/bin/env bash
# Deletes every resource the project created. Run it when the project is over.
set -euo pipefail
cd "$(dirname "$0")/.."
source config/cpds.env
export AWS_REGION="$CPDS_REGION" AWS_DEFAULT_REGION="$CPDS_REGION"
P="$CPDS_PROJECT"

read -r -p "This deletes the web app, all data in s3://${CPDS_BUCKET} and the job history. Type DELETE to continue: " answer
[ "$answer" = "DELETE" ] || { echo "Cancelled."; exit 1; }

IDS=$(aws ec2 describe-instances --filters Name=tag:Project,Values="$P" \
      Name=instance-state-name,Values=pending,running,stopping,stopped --query 'Reservations[].Instances[].InstanceId' --output text)
if [ -n "$IDS" ]; then
  aws ec2 terminate-instances --instance-ids $IDS >/dev/null
  echo "waiting for the instances to terminate..."
  aws ec2 wait instance-terminated --instance-ids $IDS
fi
for alloc in $(aws ec2 describe-addresses --filters Name=tag:Project,Values="$P" --query 'Addresses[].AllocationId' --output text); do
  aws ec2 release-address --allocation-id "$alloc"
done
aws ec2 delete-launch-template --launch-template-name "$CPDS_LAUNCH_TEMPLATE" >/dev/null 2>&1 || true
for name in "${P}-cluster-sg" "${P}-ui-sg"; do
  id=$(aws ec2 describe-security-groups --filters Name=group-name,Values="$name" --query 'SecurityGroups[0].GroupId' --output text)
  [ "$id" != "None" ] && aws ec2 delete-security-group --group-id "$id" || true
done
for role in "${P}-node-role" "${P}-ui-role"; do
  aws iam remove-role-from-instance-profile --instance-profile-name "$role" --role-name "$role" 2>/dev/null || true
  aws iam delete-instance-profile --instance-profile-name "$role" 2>/dev/null || true
  aws iam delete-role-policy --role-name "$role" --policy-name "${role}-policy" 2>/dev/null || true
  aws iam delete-role --role-name "$role" 2>/dev/null || true
done
for table in "$CPDS_JOBS_TABLE" "$CPDS_DATASETS_TABLE"; do
  aws dynamodb delete-table --table-name "$table" >/dev/null 2>&1 || true
done
aws s3 rm "s3://${CPDS_BUCKET}" --recursive --only-show-errors || true
aws s3api delete-bucket --bucket "$CPDS_BUCKET" || true
echo "All project resources are deleted. (The AWS budget alert stays; it costs nothing.)"
