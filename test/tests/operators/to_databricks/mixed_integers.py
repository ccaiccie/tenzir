# runner: python
# assertions: {fixtures: {databricks: {creates: 1, staged_files: 2, rows: {main.security.mixed: 0}}}}

from databricks_test_utils import check_failure

check_failure("mixed", row="{n: 1}, {n: uint(2)}")
