#!/usr/bin/env bash
# Muse hook: pull new QQ bursts from the front server and wake the
# QQ worker when there is work. Register it as a Muse hook with a 5 s
# poll interval (see qq-relay-hook.json).
#
# Never talks to the QQ gateway itself — the front server's qq-front
# is the only gateway driver; this script only moves files over SSH.
#
# Latency design:
#  * fetch_inbox.py --wait 4: one SSH call long-polls the front server
#    up to 4 s, so a burst arriving mid-wait is picked up at once
#    instead of on the next tick; the ssh ControlMaster connection is
#    reused across polls. The hook itself stays a short poll that
#    returns — it must not become a resident loop.
#  * The wake payload carries the burst contents (texts, sender, media
#    paths, burst path — see qq-relay-burst-summary.py), so a cold
#    worker can reply in 1-2 tool rounds without reading files first.
#  * The SCRIPT claims bursts (mv inbox -> processing) before waking,
#    so a slow-starting worker is not re-woken on every poll while its
#    burst sits unclaimed. One wake = one batch in processing/.
#  * While a warm worker is waiting (marker touched by
#    qq-relay-warm-wait.sh), this script stays silent and does not
#    claim: the warm worker fetches and claims itself.
#  * Claims untouched in processing/ for >10 minutes are stale: they
#    are moved back to inbox/ to be claimed and woken again.
#
# Requires the Muse hook runtime ($HATCH_HOOK_RUNTIME: silent/log/wake)
# and the RELAY_* environment of muse_client/relay.py.
set -euo pipefail
source "$HATCH_HOOK_RUNTIME"

REPO="${QQ_MUSE_RELAY_DIR:-$HOME/qq-muse-relay}"
STATE_DIR="$HOME/hooks/state"
LOCAL_DIR="${RELAY_INBOX_DIR:-$HOME/messaging-relay/inbox}"
PROC_DIR="${RELAY_PROC_DIR:-$HOME/messaging-relay/processing}"
WARM_MARKER="$STATE_DIR/qq-relay-warm"
TIMING_LOG="${RELAY_TIMING_LOG:-$HOME/messaging-relay/timing.log}"
SUMMARY_HELPER="$REPO/muse_side/qq-relay-burst-summary.py"
FETCH="$REPO/muse_client/fetch_inbox.py"

# Self-lock: overlapping scheduler invocations must not fetch/claim
# concurrently. A run that cannot take the lock is a no-op.
mkdir -p "$STATE_DIR"
exec 9>"$STATE_DIR/qq-relay-watch.lock"
if ! flock -n 9; then
  silent "another relay watch run in progress" '{}'
  exit 0
fi
mkdir -p "$LOCAL_DIR" "$PROC_DIR" "$(dirname "$TIMING_LOG")"

count_json() { find "$1" -maxdepth 1 -name '*.json' 2>/dev/null | wc -l | tr -d ' '; }

make_payload() {
  local pending="$1" inbox_n="$2"
  shift 2
  python3 "$SUMMARY_HELPER" --pending "$pending" --inbox "$inbox_n" \
    --dir "$PROC_DIR" --inbox-dir "$LOCAL_DIR" "$@" 2>/dev/null \
    || printf '{"pending":%s,"inbox":%s,"dir":"%s","inbox_dir":"%s","bursts":[]}' \
         "$pending" "$inbox_n" "$PROC_DIR" "$LOCAL_DIR"
}

# Warm worker active? (marker touched within the last 30 s)
if [ -f "$WARM_MARKER" ]; then
  age=$(( $(date +%s) - $(stat -c %Y "$WARM_MARKER") ))
  if [ "$age" -lt 30 ]; then
    silent "warm worker active" '{}'
    exit 0
  fi
fi

claimed=0
claimed_files=()
if [ "${HATCH_HOOK_DRY_RUN:-0}" != "1" ]; then
  # Stale-claim recovery (>10 min untouched in processing/).
  find "$PROC_DIR" -maxdepth 1 -name '*.json' -mmin +10 -exec mv -t "$LOCAL_DIR" -- {} + 2>/dev/null || true

  if ! python3 "$FETCH" --wait 4 --local-dir "$LOCAL_DIR" >/dev/null 2>>"$STATE_DIR/qq-relay-fetch.err"; then
    log "fetch_failed" '{"detail":"fetch_inbox.py exited non-zero; see ~/hooks/state/qq-relay-fetch.err"}'
  fi

  # Claim everything waiting into processing/ for the worker.
  for f in "$LOCAL_DIR"/*.json; do
    [ -e "$f" ] || continue
    dest="$PROC_DIR/$(basename "$f")"
    if mv -- "$f" "$PROC_DIR"/ && touch "$dest"; then
      claimed=1
      claimed_files+=("$dest")
    fi
  done
fi

pending="$(count_json "$PROC_DIR")"
inbox_n="$(count_json "$LOCAL_DIR")"
# Wake only for work this run newly claimed: a batch already sitting in
# processing/ was woken when it was claimed, and waking again on every
# poll while its worker cold-starts causes duplicate racing workers.
# Dry runs never claim, so there judge by what is already waiting.
if [ "${HATCH_HOOK_DRY_RUN:-0}" = "1" ]; then
  if [ "$pending" -gt 0 ] || [ "$inbox_n" -gt 0 ]; then
    dry_files=()
    for f in "$PROC_DIR"/*.json "$LOCAL_DIR"/*.json; do
      [ -e "$f" ] && dry_files+=("$f")
    done
    wake "new_relay_messages" "$(make_payload "$pending" "$inbox_n" ${dry_files[@]+"${dry_files[@]}"})"
  else
    silent "no new relay messages" '{}'
  fi
elif [ "$claimed" -gt 0 ]; then
  date +'%s.%N wake' >> "$TIMING_LOG" || true
  wake "new_relay_messages" "$(make_payload "$pending" "$inbox_n" ${claimed_files[@]+"${claimed_files[@]}"})"
elif [ "$pending" -gt 0 ]; then
  silent "already claimed, worker handling" '{}'
else
  silent "no new relay messages" '{}'
fi
