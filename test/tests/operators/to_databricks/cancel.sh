#!/bin/sh
# runner: shell
# assertions: {fixtures: {databricks: {canceled: 1, staged_files: 1, max_stall_seconds: 4}}}
set -eu

# The fixture stalls both the poll and the cancel response for 12 seconds.
# Disable automatic forced cancellation so only the second SIGINT can abort.
export TENZIR_SHUTDOWN_GRACE_PERIOD=0s
log="$TENZIR_TMP_DIR/diagnostics"
run-command "$TENZIR_BINARY" --nova --bare-mode --console-verbosity=warning \
  "$(cat "$TENZIR_INPUTS/cancel.tql")" >"$log" 2>&1 &
pid=$!
trap 'kill -KILL "$pid" 2>/dev/null || true' EXIT
# SignalGuard installs its own SIGINT handler before execution starts.
attempts=0
until [ -f "$DATABRICKS_ROOT/polling" ]; do
  attempts=$((attempts + 1))
  if [ "$attempts" -gt 400 ] || ! kill -0 "$pid" 2>/dev/null; then
    cat "$log" >&2
    exit 1
  fi
  sleep 0.1
done

# Request shutdown, then force cancellation once the first signal was handled.
kill -INT "$pid"
attempts=0
sent_second=false
while kill -0 "$pid" 2>/dev/null; do
  attempts=$((attempts + 1))
  if [ "$attempts" -gt 40 ]; then
    cat "$log" >&2
    exit 1
  fi
  if [ "$sent_second" = false ] && grep -q 'initiating graceful shutdown' "$log"; then
    kill -INT "$pid"
    sent_second=true
  fi
  sleep 0.1
done
status=0
wait "$pid" || status=$?
trap - EXIT
if [ "$sent_second" != true ] || [ "$status" -ne 1 ] || grep -q 'Read cancelled' "$log"; then
  cat "$log" >&2
  exit 1
fi
test -f "$DATABRICKS_ROOT/canceling"
echo 'stopped during a stalled poll without waiting for remote cleanup'
