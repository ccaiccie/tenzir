# runner: python
# assertions: {fixtures: {databricks: {staged_files: 1}}}

from databricks_test_utils import check_failure

check_failure("echo", oauth=True)
