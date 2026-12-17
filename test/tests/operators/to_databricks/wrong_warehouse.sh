#!/bin/sh
# runner: shell
# assertions: {fixtures: {databricks: {creates: 0, staged_files: 1}}}
sh "$TENZIR_INPUTS/check-recovery.sh" wrong_warehouse.tql
