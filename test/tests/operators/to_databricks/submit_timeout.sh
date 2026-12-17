#!/bin/sh
# runner: shell
# assertions: {fixtures: {databricks: {staged_files: 1, max_stall_seconds: 7, canceled: 0}}}
sh "$TENZIR_INPUTS/check-recovery.sh" submit_timeout.tql
