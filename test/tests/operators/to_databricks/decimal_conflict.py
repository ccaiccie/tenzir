# runner: python
# assertions: {fixtures: {databricks: {creates: 0, staged_files: 1, rows: {main.security.existing: 0}}}}

from databricks_test_utils import check_failure

check_failure("existing", row="{id: 18446744073709551615}")
