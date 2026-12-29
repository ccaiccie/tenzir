#!/bin/sh
# runner: shell
# assertions: {fixtures: {databricks: {rows: {main.security.events: 5}, staged_files: 1}}}
sh "$TENZIR_INPUTS/check-recovery.sh" type_conflict.tql
