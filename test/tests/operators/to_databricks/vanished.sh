#!/bin/sh
# runner: shell
# assertions: {fixtures: {databricks: {creates: 1, uploads: 1, staged_files: 1}}}
sh "$TENZIR_INPUTS/check-recovery.sh" vanished.tql
