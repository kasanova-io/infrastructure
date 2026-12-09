#!/usr/bin/env bash
# ABOUTME: Pings Telegram when a persistent hertz filesystem crosses the warning or critical threshold.
# ABOUTME: Installed at /home/ren/scripts/disk-alert.sh; runs from ren's crontab every 15 min (see crontab.txt).
#
# Warning (>= WARN_PCT): one message per WARN_COOLDOWN_SECONDS (default 24h), so a
# long-running warning does not turn into hourly noise that gets ignored.
# Critical (>= CRIT_PCT): one message per CRIT_COOLDOWN_SECONDS (default 1h).
# A mount that moves from warning to critical alerts immediately.
# Each message carries the change since the previous alert for that mount.
#
# DRY_RUN=1 prints the messages instead of sending them.

set -uo pipefail

WARN_PCT="${WARN_PCT:-80}"
CRIT_PCT="${CRIT_PCT:-90}"
WARN_COOLDOWN_SECONDS="${WARN_COOLDOWN_SECONDS:-86400}"
CRIT_COOLDOWN_SECONDS="${CRIT_COOLDOWN_SECONDS:-3600}"
ENV_FILE="${ENV_FILE:-/home/ren/Kasanova/env/observability/.env.prod}"
STATE_DIR="${STATE_DIR:-/home/ren/.local/state/disk-alert}"
DRY_RUN="${DRY_RUN:-0}"

mkdir -p "$STATE_DIR"

if [ "$DRY_RUN" != "1" ]; then
    [ -f "$ENV_FILE" ] || { echo "env file missing: $ENV_FILE" >&2; exit 1; }
    # shellcheck disable=SC1090
    set -a; source "$ENV_FILE"; set +a
fi

send() {
    if [ "$DRY_RUN" = "1" ]; then
        echo "DRY_RUN: $1"
        return 0
    fi
    # --fail-with-body: a Telegram rejection (HTTP 4xx/5xx) must fail the send,
    # otherwise the cooldown state is written and the alert is silently lost.
    curl -sS --fail-with-body --max-time 10 \
        "https://api.telegram.org/bot${TELEGRAM_BOT_TOKEN}/sendMessage" \
        -d "chat_id=${TELEGRAM_CHAT_ID}" \
        --data-urlencode "text=$1" \
        > /dev/null
}

status=0
# Persistent filesystems only. Container bind mounts (buildkit, overlay rootfs)
# appear as ext4 too; they are transient, often unreadable, and duplicate "/".
while IFS= read -r MOUNT; do
    case "$MOUNT" in
        /var/lib/docker/*|/run/*|/proc/*|/sys/*|/snap/*) continue ;;
    esac
    LINE=$(df -P -B1 "$MOUNT" 2>/dev/null | awk 'NR==2 {gsub("%","",$5); print $5, $4}') || true
    [ -n "$LINE" ] || { echo "df failed for $MOUNT" >&2; status=1; continue; }
    read -r USAGE AVAIL_BYTES <<< "$LINE"
    AVAIL=$(numfmt --to=iec "$AVAIL_BYTES")

    KEY="${MOUNT//\//_}"; [ "$KEY" = "_" ] && KEY="root"
    STATE_FILE="$STATE_DIR/$KEY"

    if [ "$USAGE" -ge "$CRIT_PCT" ]; then
        LEVEL=critical; COOLDOWN=$CRIT_COOLDOWN_SECONDS
    elif [ "$USAGE" -ge "$WARN_PCT" ]; then
        LEVEL=warning; COOLDOWN=$WARN_COOLDOWN_SECONDS
    else
        rm -f "$STATE_FILE"
        continue
    fi

    NOW=$(date +%s)
    LAST_TS=0; LAST_LEVEL=""; LAST_USAGE=""
    [ -f "$STATE_FILE" ] && read -r LAST_TS LAST_LEVEL LAST_USAGE < "$STATE_FILE"
    if [ "$LAST_LEVEL" = "$LEVEL" ] && [ $((NOW - LAST_TS)) -lt "$COOLDOWN" ]; then
        continue
    fi

    DELTA=""
    if [ -n "$LAST_USAGE" ]; then
        HOURS=$(( (NOW - LAST_TS) / 3600 ))
        DELTA=" Was ${LAST_USAGE}% ${HOURS}h ago."
    fi
    if [ "$LEVEL" = critical ]; then
        MSG="CRITICAL: hertz disk ${MOUNT} at ${USAGE}% (${AVAIL} free).${DELTA} Critical threshold ${CRIT_PCT}%, repeats hourly."
    else
        MSG="Warning: hertz disk ${MOUNT} at ${USAGE}% (${AVAIL} free).${DELTA} Warning threshold ${WARN_PCT}%, repeats daily; critical at ${CRIT_PCT}%."
    fi

    if send "$MSG"; then
        echo "$NOW $LEVEL $USAGE" > "$STATE_FILE"
    else
        echo "telegram send failed for $MOUNT" >&2
        status=1
    fi
done < <(findmnt -rn -t ext4,xfs,btrfs -o TARGET)

exit "$status"
