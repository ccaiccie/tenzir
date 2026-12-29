#!/bin/sh
# The TQL runner compares diagnostics literally. Check the real batch path
# against the fixture before replacing random IDs in the snapshot.
set -eu
log="$TENZIR_TMP_DIR/diagnostics"
status=0
run-command "$TENZIR_BINARY" --nova --bare-mode --console-verbosity=warning \
  "$(cat "$TENZIR_INPUTS/$1")" >"$log" 2>&1 || status=$?
if [ "$status" -ne "${2:-1}" ]; then
  cat "$log" >&2
  exit 1
fi

# Normalize only the directory that actually contains the retained files.
set -- "$DATABRICKS_ROOT"/volumes/main/security/staging/*/tenzir-*/*.parquet
if [ ! -f "$1" ]; then
  cat "$log" >&2
  exit 1
fi
batch=${1%/*}
sed -E "s|${batch##*/}|<batch>|g; s|tenzir-[0-9a-f-]{36}\.parquet|<file>|g" "$log"
