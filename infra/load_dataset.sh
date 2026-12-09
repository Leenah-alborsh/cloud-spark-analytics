#!/usr/bin/env bash
# Copies NYC TLC yellow-taxi trip records (public open data) into the project bucket and
# registers two datasets in the web app:
#   - one month (quick tests and demos)
#   - several months (the large dataset used for the performance evaluation)
# Change the months with:  MONTHS="2024-01 2024-02" bash infra/load_dataset.sh
set -euo pipefail
cd "$(dirname "$0")/.."
source config/cpds.env
export AWS_REGION="$CPDS_REGION" AWS_DEFAULT_REGION="$CPDS_REGION"

MONTHS="${MONTHS:-2024-01 2024-02 2024-03 2024-04 2024-05 2024-06}"
BASE="https://d37ci6vzurychx.cloudfront.net"
SOURCE="NYC Taxi and Limousine Commission (TLC) Trip Record Data, yellow taxi, https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page"
PREFIX="datasets/nyc-taxi-full"
TMP=$(mktemp -d)
trap 'rm -rf "$TMP"' EXIT

for m in $MONTHS; do
  key="${PREFIX}/yellow_tripdata_${m}.parquet"
  if aws s3api head-object --bucket "$CPDS_BUCKET" --key "$key" >/dev/null 2>&1; then
    echo "$key already in S3"; continue
  fi
  echo "downloading ${m} ..."
  curl -fL --retry 3 -o "$TMP/month.parquet" "${BASE}/trip-data/yellow_tripdata_${m}.parquet"
  aws s3 cp "$TMP/month.parquet" "s3://${CPDS_BUCKET}/${key}" --only-show-errors
  rm -f "$TMP/month.parquet"
  echo "$key copied"
done

ZONES_KEY="reference/taxi_zone_lookup.csv"
ZONES_PATH="s3://${CPDS_BUCKET}/${ZONES_KEY}"
if ! aws s3api head-object --bucket "$CPDS_BUCKET" --key "$ZONES_KEY" >/dev/null 2>&1; then
  if curl -fL -o "$TMP/zones.csv" "${BASE}/misc/taxi+_zone_lookup.csv" \
     || curl -fL -o "$TMP/zones.csv" "${BASE}/misc/taxi_zone_lookup.csv"; then
    aws s3 cp "$TMP/zones.csv" "s3://${CPDS_BUCKET}/${ZONES_KEY}" --only-show-errors
    echo "zone lookup copied"
  else
    echo "zone lookup not found: the borough items of FP-Growth will be skipped"
    ZONES_PATH=""
  fi
fi

FIRST=$(echo "$MONTHS" | awk '{print $1}')
LAST=$(echo "$MONTHS" | awk '{print $NF}')
COUNT=$(echo "$MONTHS" | wc -w | tr -d ' ')
QUICK_PREFIX="datasets/nyc-taxi-${FIRST}"
aws s3 cp "s3://${CPDS_BUCKET}/${PREFIX}/yellow_tripdata_${FIRST}.parquet" \
  "s3://${CPDS_BUCKET}/${QUICK_PREFIX}/yellow_tripdata_${FIRST}.parquet" --only-show-errors

register() {  # id name prefix date_from date_to files
  local size
  size=$(aws s3 ls "s3://${CPDS_BUCKET}/$3/" --recursive --summarize | awk '/Total Size/ {print $3}')
  cat > "$TMP/item.json" <<EOF
{"dataset_id":{"S":"$1"},"name":{"S":"$2"},"path":{"S":"s3://${CPDS_BUCKET}/$3/"},"format":{"S":"parquet"},
 "options":{"S":"{}"},"size_bytes":{"N":"${size:-0}"},"files":{"N":"$6"},"preset":{"S":"nyc_taxi"},
 "zones_path":{"S":"${ZONES_PATH}"},"date_from":{"S":"$4"},"date_to":{"S":"$5"},
 "source":{"S":"${SOURCE}"},"uploaded_at":{"S":"$(date -u +%Y-%m-%dT%H:%M:%SZ)"}}
EOF
  aws dynamodb put-item --table-name "$CPDS_DATASETS_TABLE" --item "file://$TMP/item.json"
  echo "registered dataset $1 ($(numfmt --to=iec "${size:-0}" 2>/dev/null || echo "$size bytes"))"
}
register "nyc-taxi-${FIRST}" "NYC yellow taxi ${FIRST} (1 month)" "$QUICK_PREFIX" \
  "${FIRST}-01" "$(date -u -d "${FIRST}-01 +1 month" +%Y-%m-%d)" 1
register "nyc-taxi-full" "NYC yellow taxi ${FIRST} to ${LAST} (${COUNT} months)" "$PREFIX" \
  "${FIRST}-01" "$(date -u -d "${LAST}-01 +1 month" +%Y-%m-%d)" "$COUNT"
echo "Done. The datasets appear on the Datasets page of the web app."
