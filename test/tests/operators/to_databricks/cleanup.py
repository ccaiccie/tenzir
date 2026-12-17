# runner: python
# assertions: {fixtures: {databricks: {token_requests: 1, staged_files: 1, rows: {main.security.cleanup: 1}}}}

from databricks_test_utils import check_failure

check_failure("cleanup", oauth=True, directory="reject-cleanup", committed=True)
