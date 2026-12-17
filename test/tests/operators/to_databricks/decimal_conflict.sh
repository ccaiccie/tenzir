#!/bin/sh
# runner: shell
# assertions: {fixtures: {databricks: {creates: 0, staged_files: 1, rows: {main.security.existing: 0}}}}
sh "$TENZIR_INPUTS/check-recovery.sh" decimal_conflict.tql
