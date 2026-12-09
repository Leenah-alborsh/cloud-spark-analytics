#!/bin/bash
# Runs on every Spark worker. If the master stops answering for about 4 minutes
# (for example after it terminated the cluster), this worker shuts down. The launch
# template sets "shutdown behaviour = terminate", so shutting down deletes the instance.
MASTER_IP="$1"
fails=0
connected=0
start=$(date +%s)
while true; do
  if timeout 3 bash -c "</dev/tcp/${MASTER_IP}/7077" 2>/dev/null; then
    connected=1
    fails=0
  else
    fails=$((fails + 1))
  fi
  now=$(date +%s)
  if [ "$connected" -eq 1 ] && [ "$fails" -ge 8 ]; then
    logger "cpds-watchdog: master ${MASTER_IP} unreachable for 4 minutes, shutting down"
    shutdown -h now
  fi
  if [ "$connected" -eq 0 ] && [ $((now - start)) -gt 1500 ]; then
    logger "cpds-watchdog: never reached master ${MASTER_IP}, shutting down"
    shutdown -h now
  fi
  sleep 30
done
