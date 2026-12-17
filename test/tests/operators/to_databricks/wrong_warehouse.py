# runner: python
# assertions: {fixtures: {databricks: {creates: 0, staged_files: 1}}}

from databricks_test_utils import check_failure

check_failure("events", warehouse="0000000000000000")
