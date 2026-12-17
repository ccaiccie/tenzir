"""Check the real recovery directory before normalizing random IDs."""

import os
import re
import shlex
import subprocess
import time
from pathlib import Path


def check_failure(
    table: str,
    *,
    row: str = "{id: 1}",
    oauth: bool = False,
    warehouse: str = "abcdef0123456789",
    timeout: str = "",
    directory: str = "tenzir",
    committed: bool = False,
) -> None:
    auth = (
        'client_id=env("DATABRICKS_CLIENT_ID"), client_secret=env("DATABRICKS_CLIENT_SECRET")'
        if oauth
        else 'token=env("DATABRICKS_TOKEN")'
    )
    query = f'''from {row}
to_databricks "main.security.{table}",
  workspace=env("DATABRICKS_WORKSPACE"),
  warehouse_id="{warehouse}",
  volume="/Volumes/main/security/staging/{directory}",
  {auth}{timeout}'''
    result = subprocess.run(
        [
            *shlex.split(os.environ["TENZIR_BINARY"]),
            "--nova",
            "--console-verbosity=warning",
            query,
        ],
        capture_output=True,
        check=False,
        text=True,
        timeout=60,
    )
    assert result.returncode == (0 if committed else 1), (
        result.returncode,
        result.stderr,
    )
    message = result.stderr
    if timeout:
        marker = "polling" if table == "stuck" else "submitting"
        started = (Path(os.environ["DATABRICKS_ROOT"]) / marker).stat().st_mtime
        assert time.time() - started < 7, "waited for the 12s response"
        assert "did not finish within 2s" in message, message
    match = re.search(r"`(/Volumes/[^`]+/tenzir-[0-9a-f-]{36})`", message)
    assert match, message
    folder = (
        Path(os.environ["DATABRICKS_ROOT"])
        / "volumes"
        / match[1].removeprefix("/Volumes/")
    )
    assert folder.is_dir() and list(folder.glob("*.parquet")), message
    message = message.replace(folder.name, "<batch>")
    print(re.sub(r"tenzir-[0-9a-f-]{36}\.parquet", "<file>", message).rstrip())
