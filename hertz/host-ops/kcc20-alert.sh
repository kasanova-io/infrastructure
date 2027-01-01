#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"
set -a
source "${1:-archive.env}"
set +a
state="$ARCHIVE_DIR/last-warning"
if message=$(python3 kcc20_health.py); then
    if [[ -f "$state" ]]; then unlink "$state"; fi
    exit 0
fi
now=$(date +%s)
if [[ -f "$state" ]] && ((now - $(cat "$state") < 1800)); then exit 0; fi
message="KCC20 $ENVIRONMENT on $(hostname) — ${message:-monitor could not read worker or archive}"
if [[ ${DRY_RUN:-0} == 1 ]]; then echo "$message"; exit 0; fi
source "$ALERT_ENV"
curl -fsS --max-time 10 "https://api.telegram.org/bot${TELEGRAM_BOT_TOKEN}/sendMessage" \
    -d "chat_id=${TELEGRAM_CHAT_ID}" --data-urlencode "text=$message" >/dev/null
echo "$now" > "$state"
