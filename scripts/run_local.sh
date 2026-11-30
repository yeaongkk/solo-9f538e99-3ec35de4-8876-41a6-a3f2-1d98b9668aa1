#!/usr/bin/env bash
# Start both receivers and the gateway as local processes.
# Usage: scripts/run_local.sh   (Ctrl-C stops everything)
set -euo pipefail
cd "$(dirname "$0")/.."
export PYTHONPATH=.

RECEIVER_NAME=receiver-old DATA_PORT=9001 CONTROL_PORT=19001 \
  ARCHIVE_PROCESS_DELAY_MS=150 python3 -m receiver.server &
RECEIVER_NAME=receiver-new DATA_PORT=9002 CONTROL_PORT=19002 \
  ARCHIVE_PROCESS_DELAY_MS=0 python3 -m receiver.server &
ENDPOINTS=receiver-old@127.0.0.1:9001,receiver-new@127.0.0.1:9002 \
  CONTROL_URLS=receiver-old=http://127.0.0.1:19001,receiver-new=http://127.0.0.1:19002 \
  STAGING_CAP_BYTES=65536 PORT=8000 python3 -m gateway.app &

trap 'kill $(jobs -p) 2>/dev/null || true' EXIT
echo "gateway:       http://127.0.0.1:8000  (POST /docs, GET /gateway/stats, /gateway/overview)"
echo "receiver-old:  h2c :9001, control http://127.0.0.1:19001"
echo "receiver-new:  h2c :9002, control http://127.0.0.1:19002"
wait
