#!/bin/bash
# Self-healing wrapper around run_ai_backfill.py.
#
# The production AI backlog occasionally loses its DB connection mid-run
# ("SSL connection has been closed unexpectedly") from a network condition
# outside this process's control (see investigation notes, Dec 2026: ruled
# out Postgres idle/statement timeouts, client-side TCP keepalive config,
# and a host-level firewall on this VM -- root cause not pinned down).
# run_ai_backfill.py already detects the drop and exits cleanly rather than
# corrupting state, and its settlement tracking (ai_extraction_attempts by
# crime_id + input hash) makes a full restart safe and cheap: already-done
# work is skipped fast. This loop just relaunches it until the backlog is
# actually exhausted, instead of requiring someone to notice and relaunch
# by hand every 15-20 minutes.
set -uo pipefail
cd "$(dirname "$0")/.."

LOGDIR="logs"
BACKOFF_SEC=10
DONE_MARKER="drug + accused backlog exhausted"

mkdir -p "$LOGDIR"

while true; do
    TS=$(date -u +%Y%m%dT%H%M%SZ)
    LOGFILE="$LOGDIR/ai_backfill_supervised_${TS}.log"
    echo "[supervisor] $(date -u +%FT%TZ) launching run_ai_backfill.py -> $LOGFILE"
    .venv/bin/python3 -u etl3/run_ai_backfill.py >>"$LOGFILE" 2>&1
    EXIT_CODE=$?
    echo "[supervisor] $(date -u +%FT%TZ) run_ai_backfill.py exited code=$EXIT_CODE"

    if grep -qF "$DONE_MARKER" "$LOGFILE" 2>/dev/null; then
        echo "[supervisor] backlog exhausted; stopping supervisor"
        break
    fi

    echo "[supervisor] backlog not yet exhausted; relaunching in ${BACKOFF_SEC}s"
    sleep "$BACKOFF_SEC"
done
