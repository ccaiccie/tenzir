#!/bin/sh
# runner: shell
# fixtures: [{databricks: {token_lifetime: 1}}]
# assertions: {fixtures: {databricks: {staged_files: 1, min_token_requests: 6}}}
sh "$TENZIR_INPUTS/check-recovery.sh" echoed_oauth_token.tql
