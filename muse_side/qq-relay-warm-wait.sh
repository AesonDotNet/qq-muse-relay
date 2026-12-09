#!/usr/bin/env bash
# Warm wait for the QQ worker: after finishing a batch, keep the worker
# alive and watching for follow-up bursts for a while, so a follow-up
# message does not pay a cold start. While this runs it touches the
# warm marker every few seconds; qq-relay-watch.sh sees the fresh
# marker and stays silent (no duplicate wake).
#
# Usage: qq-relay-warm-wait.sh [WAIT_SECS=180]
# Prints:
#   NEW_MESSAGES + one JSON payload line (same shape as the hook wake
#                  payload) when a burst is waiting
#   IDLE_TIMEOUT   nothing arrived within WAIT_SECS
set -uo pipefail

REPO="${QQ_MUSE_RELAY_DIR:-$HOME/qq-muse-relay}"
LOCAL_DIR="${RELAY_INBOX_DIR:-$HOME/messaging-relay/inbox}"
PROC_DIR="${RELAY_PROC_DIR:-$HOME/messaging-relay/processing}"
MARKER="$HOME/hooks/state/qq-relay-warm"
TIMING_LOG="${RELAY_TIMING_LOG:-$HOME/messaging-relay/timing.log}"
SUMMARY_HELPER="$REPO/muse_side/qq-relay-burst-summary.py"
FETCH="$REPO/muse_client/fetch_inbox.py"
WAIT_SECS="${1:-180}"
mkdir -p "$LOCAL_DIR" "$PROC_DIR" "$(dirname "$MARKER")" "$(dirname "$TIMING_LOG")"
touch "$MARKER"

end=$(( $(date +%s) + WAIT_SECS ))
while [ "$(date +%s)" -lt "$end" ]; do
  remaining=$(( end - $(date +%s) ))
  wait_arg=4
  [ "$remaining" -lt 4 ] && wait_arg="$remaining"
  [ "$wait_arg" -lt 1 ] && wait_arg=1
  python3 "$FETCH" --wait "$wait_arg" --local-dir "$LOCAL_DIR" >/dev/null 2>&1 || true
  files=()
  for f in "$LOCAL_DIR"/*.json; do
    [ -e "$f" ] && files+=("$f")
  done
  if [ "${#files[@]}" -gt 0 ]; then
    date +'%s.%N wake warm' >> "$TIMING_LOG" || true
    touch "$MARKER"
    echo "NEW_MESSAGES"
    python3 "$SUMMARY_HELPER" --pending 0 --inbox "${#files[@]}" \
      --dir "$PROC_DIR" --inbox-dir "$LOCAL_DIR" "${files[@]}" 2>/dev/null \
      || echo '{"bursts":[]}'
    exit 0
  fi
  touch "$MARKER"
done
rm -f "$MARKER"
echo "IDLE_TIMEOUT"
