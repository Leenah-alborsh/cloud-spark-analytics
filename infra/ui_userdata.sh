#!/bin/bash
# Bootstrap of the web-app server (Amazon Linux 2023). infra/setup.sh fills in the placeholders.
set -euxo pipefail
exec > >(tee -a /var/log/cpds-ui-bootstrap.log) 2>&1

BUCKET="__BUCKET__"
REGION="__REGION__"

dnf install -y python3.11 python3.11-pip

# 2 GB swap so large uploads do not exhaust the small server's memory
if [ ! -f /swapfile ]; then
  dd if=/dev/zero of=/swapfile bs=1M count=2048
  chmod 600 /swapfile
  mkswap /swapfile
  swapon /swapfile
  echo "/swapfile swap swap defaults 0 0" >> /etc/fstab
fi

mkdir -p /opt/cpds
aws s3 sync "s3://${BUCKET}/code/" /opt/cpds/ --region "$REGION" --only-show-errors
python3.11 -m pip install --quiet -r /opt/cpds/app/requirements.txt

# The start script pulls the latest code from S3 each time the service starts,
# so "bash infra/deploy_code.sh" (which restarts the server) publishes a new version.
cat > /usr/local/bin/cpds-ui-start.sh <<EOF
#!/bin/bash
aws s3 sync s3://${BUCKET}/code/ /opt/cpds/ --region ${REGION} --only-show-errors --delete || true
exec /usr/local/bin/streamlit run /opt/cpds/app/streamlit_app.py \\
  --server.port 80 --server.address 0.0.0.0 --server.headless true \\
  --server.maxUploadSize 200 --browser.gatherUsageStats false
EOF
chmod +x /usr/local/bin/cpds-ui-start.sh

cat > /etc/systemd/system/cpds-ui.service <<EOF
[Unit]
Description=CPDS web application (Streamlit)
After=network-online.target
[Service]
Environment=CPDS_CONFIG=/opt/cpds/config/cpds.env
ExecStart=/usr/local/bin/cpds-ui-start.sh
Restart=always
RestartSec=5
[Install]
WantedBy=multi-user.target
EOF
systemctl daemon-reload
systemctl enable --now cpds-ui.service
echo "cpds web app started"
