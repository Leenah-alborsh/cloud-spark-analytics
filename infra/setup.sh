#!/usr/bin/env bash
# Creates (or updates) every AWS resource of the project. Safe to run more than once.
#
#   Run it in AWS CloudShell (console region = the region you want), inside the project folder:
#       bash infra/setup.sh
#
# It creates: an S3 bucket, two DynamoDB tables, two IAM roles, two security groups,
# a launch template for the Spark nodes, the web-app server (EC2) and its fixed IP address.
set -euo pipefail
cd "$(dirname "$0")/.."

PROJECT="cpds"
REGION="${AWS_REGION:-${AWS_DEFAULT_REGION:-}}"
[ -z "$REGION" ] && REGION="$(aws configure get region || true)"
if [ -z "$REGION" ]; then echo "No AWS region found. Run: export AWS_REGION=us-east-2"; exit 1; fi
export AWS_REGION="$REGION" AWS_DEFAULT_REGION="$REGION"
ACCOUNT="$(aws sts get-caller-identity --query Account --output text)"
BUCKET="${PROJECT}-data-${ACCOUNT}-${REGION}"
JOBS_TABLE="${PROJECT}-jobs"
DATASETS_TABLE="${PROJECT}-datasets"
NODE_ROLE="${PROJECT}-node-role"
UI_ROLE="${PROJECT}-ui-role"
NODE_TYPE="${NODE_TYPE:-m7i-flex.large}"
UI_TYPE="${UI_TYPE:-t3.micro}"
LT_NAME="${PROJECT}-cluster-node"
SPARK_VERSION="3.5.10"
HADOOP_AWS_VERSION="3.3.4"      # the Hadoop version bundled with Spark 3.5.x
AWS_SDK_VERSION="1.12.262"      # the AWS SDK version hadoop-aws 3.3.4 was built with
MAVEN="https://repo1.maven.org/maven2"
TAG="Key=Project,Value=${PROJECT}"

say() { printf '\n==> %s\n' "$*"; }
none() { [ -z "$1" ] || [ "$1" = "None" ]; }

say "Account ${ACCOUNT} | region ${REGION} | bucket ${BUCKET}"

# ------------------------------------------------------------------ S3
say "S3 bucket"
if aws s3api head-bucket --bucket "$BUCKET" 2>/dev/null; then
  echo "bucket exists"
else
  if [ "$REGION" = "us-east-1" ]; then
    aws s3api create-bucket --bucket "$BUCKET" >/dev/null
  else
    aws s3api create-bucket --bucket "$BUCKET" --create-bucket-configuration LocationConstraint="$REGION" >/dev/null
  fi
  echo "bucket created"
fi
aws s3api put-public-access-block --bucket "$BUCKET" --public-access-block-configuration \
  BlockPublicAcls=true,IgnorePublicAcls=true,BlockPublicPolicy=true,RestrictPublicBuckets=true
aws s3api put-bucket-tagging --bucket "$BUCKET" --tagging "TagSet=[{${TAG}}]"
aws s3api put-bucket-lifecycle-configuration --bucket "$BUCKET" --lifecycle-configuration \
  '{"Rules":[{"ID":"abort-unfinished-uploads","Status":"Enabled","Filter":{"Prefix":""},"AbortIncompleteMultipartUpload":{"DaysAfterInitiation":1}}]}'

# ------------------------------------------------------------------ DynamoDB
say "DynamoDB tables"
make_table() {
  if aws dynamodb describe-table --table-name "$1" >/dev/null 2>&1; then echo "table $1 exists"; return; fi
  aws dynamodb create-table --table-name "$1" \
    --attribute-definitions AttributeName="$2",AttributeType=S --key-schema AttributeName="$2",KeyType=HASH \
    --provisioned-throughput ReadCapacityUnits=5,WriteCapacityUnits=5 --tags "$TAG" >/dev/null
  aws dynamodb wait table-exists --table-name "$1"
  echo "table $1 created"
}
make_table "$JOBS_TABLE" job_id
make_table "$DATASETS_TABLE" dataset_id

# ------------------------------------------------------------------ IAM
say "IAM roles"
cat > /tmp/cpds-trust.json <<EOF
{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"Service":"ec2.amazonaws.com"},"Action":"sts:AssumeRole"}]}
EOF
DATA_ACCESS=$(cat <<EOF
{"Effect":"Allow","Action":["s3:ListBucket","s3:GetBucketLocation","s3:ListBucketMultipartUploads"],"Resource":"arn:aws:s3:::${BUCKET}"},
{"Effect":"Allow","Action":["s3:GetObject","s3:PutObject","s3:DeleteObject","s3:AbortMultipartUpload","s3:ListMultipartUploadParts"],"Resource":"arn:aws:s3:::${BUCKET}/*"},
{"Effect":"Allow","Action":["dynamodb:GetItem","dynamodb:PutItem","dynamodb:UpdateItem","dynamodb:DeleteItem","dynamodb:Scan","dynamodb:Query","dynamodb:DescribeTable"],
 "Resource":["arn:aws:dynamodb:${REGION}:${ACCOUNT}:table/${JOBS_TABLE}","arn:aws:dynamodb:${REGION}:${ACCOUNT}:table/${DATASETS_TABLE}"]},
{"Effect":"Allow","Action":["ec2:DescribeInstances"],"Resource":"*"},
{"Effect":"Allow","Action":["ec2:TerminateInstances"],"Resource":"*","Condition":{"StringEquals":{"ec2:ResourceTag/Project":"${PROJECT}"}}}
EOF
)
cat > /tmp/cpds-node-policy.json <<EOF
{"Version":"2012-10-17","Statement":[
${DATA_ACCESS}
]}
EOF
cat > /tmp/cpds-ui-policy.json <<EOF
{"Version":"2012-10-17","Statement":[
${DATA_ACCESS},
{"Effect":"Allow","Action":["ec2:RunInstances"],"Resource":"*"},
{"Effect":"Deny","Action":["ec2:RunInstances"],"Resource":"arn:aws:ec2:*:*:instance/*","Condition":{"StringNotEquals":{"ec2:InstanceType":["${NODE_TYPE}"]}}},
{"Effect":"Allow","Action":["ec2:CreateTags"],"Resource":"*","Condition":{"StringEquals":{"ec2:CreateAction":"RunInstances"}}},
{"Effect":"Allow","Action":["ec2:DescribeInstanceStatus","ec2:DescribeLaunchTemplates","ec2:DescribeLaunchTemplateVersions"],"Resource":"*"},
{"Effect":"Allow","Action":["iam:PassRole"],"Resource":"arn:aws:iam::${ACCOUNT}:role/${NODE_ROLE}"}
]}
EOF
NEW_IAM=0
make_role() {
  if ! aws iam get-role --role-name "$1" >/dev/null 2>&1; then
    aws iam create-role --role-name "$1" --assume-role-policy-document file:///tmp/cpds-trust.json --tags "$TAG" >/dev/null
    NEW_IAM=1
  fi
  aws iam put-role-policy --role-name "$1" --policy-name "$1-policy" --policy-document "file://$2"
  if ! aws iam get-instance-profile --instance-profile-name "$1" >/dev/null 2>&1; then
    aws iam create-instance-profile --instance-profile-name "$1" >/dev/null
    aws iam add-role-to-instance-profile --instance-profile-name "$1" --role-name "$1"
    NEW_IAM=1
  fi
  echo "role $1 ready"
}
make_role "$NODE_ROLE" /tmp/cpds-node-policy.json
make_role "$UI_ROLE" /tmp/cpds-ui-policy.json
if [ "$NEW_IAM" = 1 ]; then echo "waiting 20 seconds for the new roles to become usable"; sleep 20; fi

# ------------------------------------------------------------------ network
say "Security groups"
VPC_ID=$(aws ec2 describe-vpcs --filters Name=isDefault,Values=true --query 'Vpcs[0].VpcId' --output text)
if none "$VPC_ID"; then echo "No default VPC in ${REGION}. Create it with: aws ec2 create-default-vpc"; exit 1; fi
make_sg() {
  local id
  id=$(aws ec2 describe-security-groups --filters Name=vpc-id,Values="$VPC_ID" Name=group-name,Values="$1" \
       --query 'SecurityGroups[0].GroupId' --output text)
  if none "$id"; then
    id=$(aws ec2 create-security-group --group-name "$1" --description "$2" --vpc-id "$VPC_ID" \
         --tag-specifications "ResourceType=security-group,Tags=[{${TAG}},{Key=Name,Value=$1}]" --query GroupId --output text)
  fi
  echo "$id"
}
UI_SG=$(make_sg "${PROJECT}-ui-sg" "Cloud Spark Analytics web app")
CLUSTER_SG=$(make_sg "${PROJECT}-cluster-sg" "Cloud Spark Analytics Spark cluster")
allow() { aws ec2 authorize-security-group-ingress "$@" >/dev/null 2>&1 || true; }
allow --group-id "$UI_SG" --protocol tcp --port 80 --cidr 0.0.0.0/0
allow --group-id "$CLUSTER_SG" --protocol -1 --source-group "$CLUSTER_SG"
allow --group-id "$CLUSTER_SG" --protocol tcp --port 8080 --source-group "$UI_SG"
echo "web app SG ${UI_SG} | cluster SG ${CLUSTER_SG}"

# ------------------------------------------------------------------ Spark S3 connector
say "Spark S3 connector jars (from Maven Central, once)"
stage() {
  if aws s3api head-object --bucket "$BUCKET" --key "$2" >/dev/null 2>&1; then echo "$2 already staged"; return; fi
  curl -fL --retry 3 -o /tmp/cpds-artifact.jar "$1"
  aws s3 cp /tmp/cpds-artifact.jar "s3://${BUCKET}/$2" --only-show-errors
  rm -f /tmp/cpds-artifact.jar
  echo "$2 staged"
}
stage "${MAVEN}/org/apache/hadoop/hadoop-aws/${HADOOP_AWS_VERSION}/hadoop-aws-${HADOOP_AWS_VERSION}.jar" artifacts/hadoop-aws.jar
stage "${MAVEN}/com/amazonaws/aws-java-sdk-bundle/${AWS_SDK_VERSION}/aws-java-sdk-bundle-${AWS_SDK_VERSION}.jar" artifacts/aws-java-sdk-bundle.jar

# ------------------------------------------------------------------ configuration + code
say "Configuration and code"
APP_PASSWORD="${APP_PASSWORD:-}"
if [ -z "$APP_PASSWORD" ] && aws s3api head-object --bucket "$BUCKET" --key code/config/cpds.env >/dev/null 2>&1; then
  APP_PASSWORD=$(aws s3 cp "s3://${BUCKET}/code/config/cpds.env" - | sed -n 's/^CPDS_APP_PASSWORD=//p')
fi
[ -z "$APP_PASSWORD" ] && APP_PASSWORD="spark-$(head -c 4 /dev/urandom | od -An -tx1 | tr -d ' \n')"
cat > config/cpds.env <<EOF
CPDS_PROJECT=${PROJECT}
CPDS_REGION=${REGION}
CPDS_BUCKET=${BUCKET}
CPDS_JOBS_TABLE=${JOBS_TABLE}
CPDS_DATASETS_TABLE=${DATASETS_TABLE}
CPDS_LAUNCH_TEMPLATE=${LT_NAME}
CPDS_NODE_TYPE=${NODE_TYPE}
CPDS_SPARK_VERSION=${SPARK_VERSION}
CPDS_IDLE_MINUTES=15
CPDS_MAX_CLUSTER_HOURS=6
CPDS_MAX_APP_WORKERS=4
CPDS_MAX_BENCH_WORKERS=8
CPDS_APP_PASSWORD=${APP_PASSWORD}
EOF
bash infra/package_code.sh

# ------------------------------------------------------------------ launch template
say "Launch template for the Spark nodes (${NODE_TYPE})"
AMI_ID=$(aws ssm get-parameter --name /aws/service/ami-amazon-linux-latest/al2023-ami-kernel-default-x86_64 \
         --query Parameter.Value --output text)
cat > /tmp/cpds-lt.json <<EOF
{"ImageId":"${AMI_ID}","InstanceType":"${NODE_TYPE}",
 "IamInstanceProfile":{"Name":"${NODE_ROLE}"},
 "SecurityGroupIds":["${CLUSTER_SG}"],
 "InstanceInitiatedShutdownBehavior":"terminate",
 "BlockDeviceMappings":[{"DeviceName":"/dev/xvda","Ebs":{"VolumeSize":20,"VolumeType":"gp3","DeleteOnTermination":true}}],
 "MetadataOptions":{"HttpTokens":"required","HttpEndpoint":"enabled"},
 "TagSpecifications":[{"ResourceType":"volume","Tags":[{"Key":"Project","Value":"${PROJECT}"}]}]}
EOF
if aws ec2 describe-launch-templates --launch-template-names "$LT_NAME" >/dev/null 2>&1; then
  VERSION=$(aws ec2 create-launch-template-version --launch-template-name "$LT_NAME" \
            --launch-template-data file:///tmp/cpds-lt.json --query LaunchTemplateVersion.VersionNumber --output text)
  aws ec2 modify-launch-template --launch-template-name "$LT_NAME" --default-version "$VERSION" >/dev/null
  echo "launch template updated (version ${VERSION})"
else
  aws ec2 create-launch-template --launch-template-name "$LT_NAME" --launch-template-data file:///tmp/cpds-lt.json \
    --tag-specifications "ResourceType=launch-template,Tags=[{${TAG}}]" >/dev/null
  echo "launch template created"
fi

# ------------------------------------------------------------------ web server
say "Web server (${UI_TYPE})"
UI_ID=$(aws ec2 describe-instances --filters Name=tag:Project,Values="$PROJECT" Name=tag:Component,Values=ui \
        Name=instance-state-name,Values=pending,running,stopping,stopped \
        --query 'Reservations[0].Instances[0].InstanceId' --output text)
if none "$UI_ID"; then
  sed -e "s|__BUCKET__|${BUCKET}|g" -e "s|__REGION__|${REGION}|g" infra/ui_userdata.sh > /tmp/cpds-ui-userdata.sh
  UI_ID=$(aws ec2 run-instances --image-id "$AMI_ID" --instance-type "$UI_TYPE" \
    --iam-instance-profile Name="$UI_ROLE" --security-group-ids "$UI_SG" \
    --credit-specification CpuCredits=standard \
    --metadata-options HttpTokens=required,HttpEndpoint=enabled \
    --block-device-mappings 'DeviceName=/dev/xvda,Ebs={VolumeSize=16,VolumeType=gp3,DeleteOnTermination=true}' \
    --user-data file:///tmp/cpds-ui-userdata.sh \
    --tag-specifications "ResourceType=instance,Tags=[{${TAG}},{Key=Component,Value=ui},{Key=Name,Value=${PROJECT}-web-app}]" \
                         "ResourceType=volume,Tags=[{${TAG}}]" \
    --query 'Instances[0].InstanceId' --output text)
  echo "web server ${UI_ID} launched"
else
  echo "web server ${UI_ID} already exists (use infra/deploy_code.sh to publish code changes)"
fi
aws ec2 wait instance-running --instance-ids "$UI_ID"

ALLOC=$(aws ec2 describe-addresses --filters Name=tag:Project,Values="$PROJECT" --query 'Addresses[0].AllocationId' --output text)
if none "$ALLOC"; then
  ALLOC=$(aws ec2 allocate-address --domain vpc --tag-specifications "ResourceType=elastic-ip,Tags=[{${TAG}}]" \
          --query AllocationId --output text)
fi
aws ec2 associate-address --allocation-id "$ALLOC" --instance-id "$UI_ID" >/dev/null
PUBLIC_IP=$(aws ec2 describe-addresses --allocation-ids "$ALLOC" --query 'Addresses[0].PublicIp' --output text)

say "Done"
echo "Web app : http://${PUBLIC_IP}   (the first start takes about 3-5 minutes)"
echo "Password: ${APP_PASSWORD}"
echo "Bucket  : s3://${BUCKET}"
echo "Next    : bash infra/load_dataset.sh   (copies the NYC taxi data into S3)"
echo "web_app_url=http://${PUBLIC_IP}" > config/outputs.txt
