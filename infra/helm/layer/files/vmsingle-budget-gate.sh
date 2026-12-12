#!/bin/sh
# vmsingle byte budget (metrics.storage.budget).
#
# Single-node VictoriaMetrics has no total-size cap: -retentionPeriod bounds
# age and -storage.minFreeDiskSpaceBytes bounds the whole filesystem, which on
# a shared hostPath is the node disk. This gate enforces a byte budget for
# vmsingle alone. It reads vmsingle's own accounting (the sum of
# vm_data_size_bytes on its /metrics) and swaps the live scrape config that
# vmsingle re-reads every -promscrape.configCheckInterval:
#
#   used >= MAX_BYTES      -> gated: the budget scrape config (vmsingle's own
#                             vm_data_size_bytes, plus the node-disk cAdvisor
#                             pair when metrics.nodeDisk is on), so ingest stops
#   used <  RESUME_BYTES   -> open: the full scrape config again
#
# Between the two thresholds the state holds (hysteresis). Stored data is
# never deleted here; -retentionPeriod reclaims it and ingest resumes.
#
# Usage: vmsingle-budget-gate.sh init|run|once
#   init  copy the full config into place (init container), then exit
#   run   loop forever (sidecar)
#   once  one evaluation, then exit (tests)
set -u

MAX_BYTES="${MAX_BYTES:?MAX_BYTES is required}"
RESUME_BYTES="${RESUME_BYTES:-$MAX_BYTES}"
CHECK_INTERVAL_SECONDS="${CHECK_INTERVAL_SECONDS:-60}"
VM_METRICS_URL="${VM_METRICS_URL:-http://127.0.0.1:8429/metrics}"
SRC_DIR="${SRC_DIR:-/etc/vmsingle-src}"
LIVE_FILE="${LIVE_FILE:-/etc/vmsingle/scrape.yaml}"
STATE_FILE="${STATE_FILE:-${LIVE_FILE%/*}/.budget-state}"

log() { echo "$(date -u +%Y-%m-%dT%H:%M:%SZ) vmsingle-budget: $*"; }

# Sum vm_data_size_bytes; print nothing when vmsingle is not answering.
used_bytes() {
  wget -q -T 10 -O - "$VM_METRICS_URL" 2>/dev/null |
    awk '/^vm_data_size_bytes[{ ]/ { s += $NF; n++ } END { if (n) printf "%.0f\n", s }'
}

# Copy $1 over the live config only when it differs, atomically (vmsingle
# must never read a half-written file).
install_config() {
  if ! cmp -s "$1" "$LIVE_FILE"; then
    cp "$1" "$LIVE_FILE.tmp" && mv "$LIVE_FILE.tmp" "$LIVE_FILE"
  fi
}

evaluate() {
  state=open
  [ -f "$STATE_FILE" ] && state="$(cat "$STATE_FILE")"
  used="$(used_bytes)"
  if [ -n "$used" ]; then
    # awk compares as numbers; budgets exceed shell integer range on 32-bit.
    if [ "$state" = open ] && awk -v u="$used" -v m="$MAX_BYTES" 'BEGIN { exit !(u >= m) }'; then
      state=gated
      log "gated: vm_data_size_bytes=$used >= budget $MAX_BYTES; scraping only the budget config until below $RESUME_BYTES"
    elif [ "$state" = gated ] && awk -v u="$used" -v r="$RESUME_BYTES" 'BEGIN { exit !(u < r) }'; then
      state=open
      log "open: vm_data_size_bytes=$used < resume $RESUME_BYTES; full scrape config restored"
    fi
  fi
  echo "$state" >"$STATE_FILE"
  if [ "$state" = gated ]; then
    install_config "$SRC_DIR/scrape-gated.yaml"
  else
    install_config "$SRC_DIR/scrape.yaml"
  fi
}

case "${1:-run}" in
  init)
    rm -f "$STATE_FILE"
    install_config "$SRC_DIR/scrape.yaml"
    ;;
  once)
    evaluate
    ;;
  run)
    log "budget $MAX_BYTES bytes, resume below $RESUME_BYTES, every ${CHECK_INTERVAL_SECONDS}s"
    while :; do
      evaluate
      sleep "$CHECK_INTERVAL_SECONDS"
    done
    ;;
  *)
    echo "usage: $0 init|run|once" >&2
    exit 2
    ;;
esac
