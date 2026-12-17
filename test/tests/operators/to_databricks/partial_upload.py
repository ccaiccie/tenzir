# runner: python
# assertions: {fixtures: {databricks: {staged_files: 1, uploads: 1, statements: []}}}

from databricks_test_utils import check_failure

check_failure("events", row="{id: 1}, {other: 2}", directory="reject-upload")
