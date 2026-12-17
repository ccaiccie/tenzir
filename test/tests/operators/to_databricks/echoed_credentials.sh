#!/bin/sh
# runner: shell
# assertions: {fixtures: {databricks: {staged_files: 1}}}
sh "$TENZIR_INPUTS/check-recovery.sh" echoed_credentials.tql
