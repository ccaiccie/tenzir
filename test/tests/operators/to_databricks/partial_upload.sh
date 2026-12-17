#!/bin/sh
# runner: shell
# assertions: {fixtures: {databricks: {staged_files: 1, uploads: 1, statements: []}}}
sh "$TENZIR_INPUTS/check-recovery.sh" partial_upload.tql
