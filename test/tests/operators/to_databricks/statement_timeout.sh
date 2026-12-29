#!/bin/sh
# runner: shell
# assertions: {fixtures: {databricks: {rows: {main.security.stuck: 0}, staged_files: 1, max_stall_seconds: 7, canceled: 1}}}
sh "$TENZIR_INPUTS/check-recovery.sh" statement_timeout.tql
