# runner: python
# assertions: {fixtures: {databricks: {staged_files: 1, canceled: 0}}}

from databricks_test_utils import check_failure

check_failure("slow_submit", timeout=", _statement_timeout=2s")
