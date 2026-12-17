# runner: python
# assertions: {fixtures: {databricks: {canceled: 1, staged_files: 1}}}

"""Abort while the workspace stalls both the poll and the cancel response."""

import os
import shlex
import signal
import subprocess
import time
from pathlib import Path

query = """from {id: 1}
to_databricks "main.security.stuck",
  workspace=env("DATABRICKS_WORKSPACE"),
  warehouse_id=env("DATABRICKS_WAREHOUSE_ID"),
  volume="/Volumes/main/security/staging/tenzir",
  token=env("DATABRICKS_TOKEN")"""
root = Path(os.environ["DATABRICKS_ROOT"])
with subprocess.Popen(
    [*shlex.split(os.environ["TENZIR_BINARY"]), "--nova", query],
    stderr=subprocess.PIPE,
) as process:
    try:
        until = time.monotonic() + 40
        while not (root / "polling").exists():
            assert process.poll() is None and time.monotonic() < until
            time.sleep(0.05)
        process.send_signal(signal.SIGINT)
        _, error = process.communicate(timeout=4)
        assert b"Read cancelled" not in error, error
        assert (root / "canceling").exists()
        print("stopped during a stalled poll without waiting for remote cleanup")
    finally:
        if process.poll() is None:
            process.kill()
