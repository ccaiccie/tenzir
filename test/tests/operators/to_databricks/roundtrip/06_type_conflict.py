# runner: python
# assertions: {fixtures: {databricks: {rows: {main.security.events: 5}, staged_files: 1}}}

from databricks_test_utils import check_failure

check_failure("events", row='{id: "six"}')
