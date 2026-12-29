#!/bin/sh
# runner: shell
# assertions: {fixtures: {databricks: {token_requests: 1, staged_files: 1, rows: {main.security.cleanup: 1}}}}
sh "$TENZIR_INPUTS/check-recovery.sh" cleanup.tql 0
