# runner: python
# assertions: {fixtures: {databricks: {rows: {main.security.stuck: 0}, staged_files: 1, canceled: 1}}}

from databricks_test_utils import check_failure

check_failure("stuck", timeout=", _statement_timeout=2s")
