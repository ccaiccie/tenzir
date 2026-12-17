#!/bin/sh
# runner: shell
# assertions: {fixtures: {databricks: {creates: 1, staged_files: 2, rows: {main.security.mixed: 0}}}}
sh "$TENZIR_INPUTS/check-recovery.sh" mixed_integers.tql
