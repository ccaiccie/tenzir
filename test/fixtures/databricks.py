"""Mock Databricks workspace for `to_databricks` tests.

This is a mock, not Databricks: no local Databricks exists. It implements the
subset of the REST APIs that `to_databricks` uses, following the official API
references:

- `POST /oidc/v1/token`: OAuth client-credentials grant with HTTP basic auth
  for service principals (workspace-level OAuth M2M).
- `PUT /api/2.0/fs/directories{path}`: creates a directory in a Unity Catalog
  volume, including its parents. Fails with 404 if the volume does not exist.
- `PUT /api/2.0/fs/files{path}?overwrite=`: uploads a file. Answers 204, 409 if
  `overwrite=false` and the file exists, and 404 for a missing volume.
- `DELETE /api/2.0/fs/files{path}`: deletes a file. Answers 204, or 404.
- `GET /api/2.1/unity-catalog/tables/{name}`: reads table IDs and column types.
- `POST /api/2.0/sql/statements/` and `GET /api/2.0/sql/statements/{id}`: the
  SQL Statement Execution API, including validation of the request fields,
  asynchronous execution that clients must poll, and failed statements that
  report `status.error` and `status.sql_state`.
- `POST /api/2.0/sql/statements/{id}/cancel`: cancels a running statement.
  Answers 200 with an empty object, and 404 for unknown statements. Later
  polls report `CANCELED`.

Every API request needs `Authorization: Bearer` with the personal access token
or an issued OAuth token. Errors use the Databricks shape
`{"error_code": "...", "message": "..."}`.

The statement API runs only the statements that the operator issues:
`CREATE TABLE ... USING DELTA` and `COPY INTO` with Parquet
files from a volume. `COPY INTO` follows the documented semantics: the table
must exist, files that a table already loaded are skipped, and with
`mergeSchema` the table gains the columns of new files while conflicting column
types fail the statement. The fixture reads Parquet files through the `duckdb`
CLI and keeps the files that a table loaded under
`$DATABRICKS_ROOT/tables/<catalog>.<schema>.<table>/`, so that tests can read
the loaded data back with DuckDB.

The table name selects special behaviors:

- `blind`: the table allows writes but denies metadata reads.
- `denied` and `forbidden`: creation and append fail, respectively.
- `no_schema`: the target schema does not exist.
- `missing_delta`: COPY INTO reports a missing Delta target.
- `unrelated_relation`: a different error shares the missing-table SQL state.
- `race` and `vanished`: a concurrent writer creates or drops the table.
- `mismatched`: polling returns success for a different statement.
- `slow`: statements run asynchronously; the first response is `PENDING`, the
  first poll `RUNNING`, and the second poll returns the result.
- `flaky`: the first `COPY INTO` loads its files but fails with
  `TEMPORARILY_UNAVAILABLE`, as for a lost response. Retrying it must not
  duplicate rows.
- `busy`: the first `COPY INTO` request receives HTTP 429 with `Retry-After`.
- `echo_id`: submission reflects the Basic credential in a pending statement ID.
- `echo`: `COPY INTO` fails with a message that repeats the `Authorization`
  header of the request, to check that diagnostics censor credentials.
- `stuck`: polling and cancellation responses stall for 12 seconds.
- `slow_submit`: submission stalls before returning the statement ID.
- The `reject-upload` directory rejects the second upload.
- The `reject-cleanup` directory rejects deletes after commit.

The volume `/Volumes/main/security/staging` and the table
`main.security.existing` exist from the start.

Environment variables:

- `DATABRICKS_WORKSPACE`: the base URL of the workspace.
- `DATABRICKS_ROOT`: the directory with the `volumes` and `tables` state.
- `DATABRICKS_TOKEN`: a valid personal access token.
- `DATABRICKS_CLIENT_ID` and `DATABRICKS_CLIENT_SECRET`: valid service
  principal credentials.
- `DATABRICKS_WAREHOUSE_ID`: the ID of the only SQL warehouse.
"""

from __future__ import annotations

import base64
import itertools
import json
import re
import shutil
import subprocess
import tempfile
import threading
import time
from dataclasses import dataclass, field
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs, unquote, urlsplit

from tenzir_test import FixtureHandle, current_options, fixture
from tenzir_test.fixtures import FixtureUnavailable

from ._utils import start_http_server

TOKEN = "dapi-test-token"
CLIENT_ID = "sp-client-id"
CLIENT_SECRET = "sp-client-secret"
BASIC_PAYLOAD = base64.b64encode(f"{CLIENT_ID}:{CLIENT_SECRET}".encode()).decode()
WAREHOUSE_ID = "abcdef0123456789"
VOLUMES = ["main/security/staging"]
TABLES = [
    "main.security.existing",
    "main.security.flaky",
    "main.security.blind",
    "main.security.stuck",
]

_IDENT = r"`((?:[^`]|``)+)`"
_TABLE = rf"{_IDENT}\.{_IDENT}\.{_IDENT}"
_CREATE = re.compile(rf"^CREATE TABLE {_TABLE} USING DELTA$")
_COPY = re.compile(
    rf"^COPY INTO {_TABLE} FROM '([^']+)' FILEFORMAT = PARQUET "
    r"FILES = \(((?:'[^']+'(?:, )?)+)\) "
    r"FORMAT_OPTIONS \('mergeSchema' = 'true'\) "
    r"COPY_OPTIONS \('mergeSchema' = 'true'\)$"
)
_WAIT_TIMEOUT = re.compile(r"^(0|[5-9]|[1-4][0-9]|50)s$")


@dataclass(frozen=True)
class Options:
    # The lifetime of issued OAuth tokens in seconds.
    token_lifetime: int = 3600
    # Rejects the first issued OAuth token once it was used, as for a token
    # that a workspace revoked.
    revoke_first_token: bool = False


@dataclass(frozen=True)
class Assertions:
    # The rows that each table holds.
    rows: dict[str, int] | None = None
    # The files left in all volumes.
    staged_files: int | None = None
    # The statements in order, with the names of staged files replaced by
    # `<file>`.
    statements: list[str] | None = None
    metadata_reads: int | None = None
    creates: int | None = None
    token_requests: int | None = None
    min_token_requests: int | None = None
    uploads: int | None = None
    # The number of statements that clients canceled.
    canceled: int | None = None
    # Time from the stalled request until the client exits.
    max_stall_seconds: int | None = None
    # Headers that every upload carried.
    upload_headers: dict[str, str] = field(default_factory=dict)


class StatementError(Exception):
    def __init__(self, error_code: str, message: str, sql_state: str) -> None:
        super().__init__(message)
        self.error_code = error_code
        self.message = message
        self.sql_state = sql_state


def _unquote_ident(value: str) -> str:
    return value.replace("``", "`")


class Server(ThreadingHTTPServer):
    def __init__(self, options: Options, root: Path, duckdb: str) -> None:
        super().__init__(("127.0.0.1", 0), Handler)
        self.options = options
        self.root = root
        self.duckdb = duckdb
        self.lock = threading.Lock()
        self.failures: list[str] = []
        self.tokens: dict[str, int] = {}
        self.revoked: set[str] = set()
        self.token_counter = itertools.count(1)
        self.token_requests = 0
        self.uploads: list[dict[str, str]] = []
        self.metadata_reads = 0
        self.statements: list[str] = []
        self.statement_counter = itertools.count(1)
        # Statement ID to its pending execution state.
        self.pending: dict[str, dict[str, Any]] = {}
        self.canceled: list[str] = []
        self.stalled_at: float | None = None
        self.attempts: dict[str, int] = {}
        # Table name to its columns and loaded files.
        self.tables: dict[str, dict[str, Any]] = {
            name: {"columns": {}, "files": set(), "rows": 0} for name in TABLES
        }
        for volume in VOLUMES:
            (root / "volumes" / volume).mkdir(parents=True)
        self.tables["main.security.existing"]["columns"] = {"id": "BIGINT"}
        (root / "tables").mkdir()

    def volume_path(self, path: str) -> Path | None:
        """Maps `/Volumes/c/s/v/...` to a local path if the volume exists."""
        parts = path.split("/")
        if len(parts) < 5 or parts[0] != "" or parts[1] != "Volumes":
            return None
        if any(part in ("", ".", "..") for part in parts[2:]):
            return None
        volume = "/".join(parts[2:5])
        if volume not in VOLUMES:
            return None
        return self.root / "volumes" / "/".join(parts[2:])

    def describe_parquet(self, path: Path) -> tuple[dict[str, str], int]:
        """Returns the columns and the number of rows of a Parquet file."""
        query = (
            f"DESCRIBE SELECT * FROM read_parquet('{path}');"
            f"SELECT count(*) AS n FROM read_parquet('{path}');"
        )
        result = subprocess.run(
            [self.duckdb, "-json", "-c", query],
            check=True,
            capture_output=True,
            text=True,
        )
        # The CLI prints one JSON array per statement.
        decoder = json.JSONDecoder()
        text = result.stdout.strip()
        described, end = decoder.raw_decode(text)
        counted, _ = decoder.raw_decode(text[end:].strip())
        columns = {row["column_name"]: row["column_type"] for row in described}
        return columns, int(counted[0]["n"])

    def execute(self, statement: str) -> dict[str, Any] | None:
        """Runs a statement and returns its result manifest and rows."""
        if match := _CREATE.match(statement):
            name = ".".join(_unquote_ident(x) for x in match.groups())
            if name == "main.security.denied":
                raise StatementError(
                    "PERMISSION_DENIED", "Missing CREATE TABLE", "42501"
                )
            if name == "main.security.race":
                self.tables[name] = {"columns": {}, "files": set(), "rows": 0}
            if name in self.tables:
                raise StatementError(
                    "BAD_REQUEST",
                    f"[TABLE_OR_VIEW_ALREADY_EXISTS] Cannot create table or "
                    f"view `{name}` because it already exists.",
                    "42P07",
                )
            self.tables[name] = {"columns": {}, "files": set(), "rows": 0}
            return None
        if match := _COPY.match(statement):
            name = ".".join(_unquote_ident(x) for x in match.groups()[:3])
            if name == "main.security.forbidden":
                raise StatementError("PERMISSION_DENIED", "Missing MODIFY", "42501")
            if name == "main.security.no_schema":
                raise StatementError(
                    "BAD_REQUEST", "[SCHEMA_NOT_FOUND] Missing schema", "42704"
                )
            if name == "main.security.vanished":
                self.tables.pop(name, None)
            table = self.require_table(name)
            directory = self.volume_path(match.group(4))
            if directory is None:
                raise StatementError(
                    "BAD_REQUEST",
                    f"[UC_VOLUME_NOT_FOUND] Volume `{match.group(4)}` does not exist.",
                    "42704",
                )
            files = re.findall(r"'([^']+)'", match.group(5))
            loaded = []
            merged = dict(table["columns"])
            for file in files:
                if file in table["files"]:
                    continue
                path = directory / file
                if not path.is_file():
                    raise StatementError(
                        "BAD_REQUEST",
                        f"[PATH_NOT_FOUND] Path does not exist: {path}.",
                        "42K03",
                    )
                columns, rows = self.describe_parquet(path)
                for column, kind in columns.items():
                    known = merged.get(column)
                    if known is None or known == kind:
                        merged[column] = kind
                    elif known.startswith("STRUCT") and kind.startswith("STRUCT"):
                        # Delta merges nested fields; keep the wider one.
                        merged[column] = max(known, kind, key=len)
                    else:
                        raise StatementError(
                            "BAD_REQUEST",
                            "[DELTA_FAILED_TO_MERGE_FIELDS] Failed to merge "
                            f"fields '{column}' and '{column}'. Failed to "
                            f"merge incompatible data types {known} and {kind}",
                            "22005",
                        )
                loaded.append((file, path, rows))
            target = self.root / "tables" / name
            target.mkdir(exist_ok=True)
            inserted = 0
            for file, path, rows in loaded:
                shutil.copyfile(path, target / file)
                table["files"].add(file)
                inserted += rows
            table["columns"] = merged
            table["rows"] += inserted
            return {
                "columns": ["num_affected_rows", "num_inserted_rows"],
                "row": [str(inserted), str(inserted)],
            }
        raise StatementError(
            "BAD_REQUEST",
            "[PARSE_SYNTAX_ERROR] Syntax error: the fixture does not support "
            "this statement.",
            "42601",
        )

    def require_table(self, name: str) -> dict[str, Any]:
        table = self.tables.get(name)
        if table is None:
            if name == "main.security.missing_delta":
                raise StatementError(
                    "BAD_REQUEST",
                    "[DELTA_MISSING_DELTA_TABLE_COPY_INTO] Table doesn't exist. "
                    "Create an empty Delta table first using CREATE TABLE "
                    "`main`.`security`.`missing_delta`.",
                    "42P01",
                )
            if name == "main.security.unrelated_relation":
                raise StatementError(
                    "BAD_REQUEST", "[OTHER_ERROR] Unresolved relation", "42P01"
                )
            raise StatementError(
                "BAD_REQUEST",
                f"[TABLE_OR_VIEW_NOT_FOUND] The table or view `{name}` cannot "
                "be found. Verify the spelling and correctness of the schema "
                "and catalog.",
                "42P01",
            )
        return table


def _statement_table(statement: str) -> str:
    for pattern in (_CREATE, _COPY):
        if match := pattern.match(statement):
            return _unquote_ident(match.group(3))
    return ""


def _normalize(statement: str) -> str:
    statement = re.sub(r"/tenzir-[0-9a-f-]{36}'", "/<batch>'", statement)
    return re.sub(r"'tenzir-[0-9a-f-]+\.parquet'", "'<file>'", statement)


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    @property
    def mock(self) -> Server:
        assert isinstance(self.server, Server)
        return self.server

    def reply(self, status: int, body: dict[str, Any] | None, **headers: str) -> None:
        payload = b"" if body is None else json.dumps(body).encode()
        self.send_response(status)
        if body is not None:
            self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(payload)))
        for name, value in headers.items():
            self.send_header(name, value)
        try:
            self.end_headers()
            self.wfile.write(payload)
        except (BrokenPipeError, ConnectionResetError):
            pass

    def error(self, status: int, error_code: str, message: str, **headers: str) -> None:
        self.reply(status, {"error_code": error_code, "message": message}, **headers)

    def body(self) -> bytes:
        length = self.headers.get("Content-Length")
        if length is None:
            return b""
        return self.rfile.read(int(length))

    def dispatch(self, method: str) -> None:
        try:
            body = self.body()
            self.route(method, body)
        except AssertionError as error:
            with self.mock.lock:
                self.mock.failures.append(str(error))
            self.error(400, "INVALID_PARAMETER_VALUE", "fixture assertion failed")

    def do_GET(self) -> None:
        self.dispatch("GET")

    def do_POST(self) -> None:
        self.dispatch("POST")

    def do_PUT(self) -> None:
        self.dispatch("PUT")

    def do_DELETE(self) -> None:
        self.dispatch("DELETE")

    def authorized(self) -> bool:
        header = self.headers.get("Authorization", "")
        if not header.startswith("Bearer "):
            self.error(
                401,
                "UNAUTHENTICATED",
                "Credential was not sent or was of an unsupported type for this API.",
            )
            return False
        token = header.removeprefix("Bearer ")
        with self.mock.lock:
            if token == TOKEN:
                return True
            if token in self.mock.tokens and token not in self.mock.revoked:
                if (
                    self.mock.options.revoke_first_token
                    and self.mock.tokens[token] == 1
                ):
                    # The first use succeeds, later uses fail.
                    self.mock.revoked.add(token)
                return True
        self.error(401, "UNAUTHENTICATED", "Invalid access token.")
        return False

    def route(self, method: str, body: bytes) -> None:
        assert BASIC_PAYLOAD not in unquote(self.path), "credential in request URL"
        url = urlsplit(self.path)
        path = url.path
        if path == "/oidc/v1/token" and method == "POST":
            self.handle_token(body)
            return
        if not self.authorized():
            return
        if method == "DELETE" and "/reject-cleanup/" in path:
            self.error(401, "UNAUTHENTICATED", "Expired after commit")
            return
        if path.startswith("/api/2.0/fs/directories/") and method == "DELETE":
            target = unquote(path.removeprefix("/api/2.0/fs/directories"))
            folder = self.mock.volume_path(target)
            assert folder and re.fullmatch("tenzir-[0-9a-f-]{36}", folder.name)
            folder.rmdir()
            self.reply(204, None)
            return
        if path.startswith("/api/2.0/fs/directories/") and method == "PUT":
            self.handle_directory(unquote(path.removeprefix("/api/2.0/fs/directories")))
            return
        if path.startswith("/api/2.0/fs/files/") and method in ("PUT", "DELETE"):
            target = unquote(path.removeprefix("/api/2.0/fs/files"))
            if method == "PUT":
                self.handle_upload(target, parse_qs(url.query), body)
            else:
                self.handle_delete(target)
            return
        prefix = "/api/2.1/unity-catalog/tables/"
        if path.startswith(prefix) and method == "GET":
            name = unquote(path.removeprefix(prefix))
            with self.mock.lock:
                self.mock.metadata_reads += 1
                table = self.mock.tables.get(name)
                if name == "main.security.blind":
                    self.error(403, "PERMISSION_DENIED", "Metadata unavailable")
                elif table is None:
                    self.error(404, "TABLE_DOES_NOT_EXIST", "No table")
                else:
                    self.reply(
                        200,
                        {
                            "table_id": name,
                            "columns": [
                                {"name": key, "type_text": value}
                                for key, value in table["columns"].items()
                            ],
                        },
                    )
            return
        if path == "/api/2.0/sql/statements/" and method == "POST":
            self.handle_statement(body)
            return
        if (
            path.startswith("/api/2.0/sql/statements/")
            and path.endswith("/cancel")
            and method == "POST"
        ):
            prefix = path.removeprefix("/api/2.0/sql/statements/")
            self.handle_cancel(unquote(prefix.removesuffix("/cancel")))
            return
        if path.startswith("/api/2.0/sql/statements/") and method == "GET":
            self.handle_poll(unquote(path.removeprefix("/api/2.0/sql/statements/")))
            return
        self.error(404, "ENDPOINT_NOT_FOUND", f"No API found for '{method} {path}'")

    def handle_token(self, body: bytes) -> None:
        with self.mock.lock:
            self.mock.token_requests += 1
        assert (
            self.headers.get("Content-Type") == "application/x-www-form-urlencoded"
        ), self.headers.get("Content-Type")
        form = parse_qs(body.decode())
        assert form.get("grant_type") == ["client_credentials"], form
        assert form.get("scope") == ["all-apis"], form
        if self.headers.get("Authorization") != f"Basic {BASIC_PAYLOAD}":
            self.reply(
                401,
                {
                    "error": "invalid_client",
                    "error_description": "Client authentication failed",
                },
            )
            return
        with self.mock.lock:
            number = next(self.mock.token_counter)
            token = f"oauth-token-{number}"
            self.mock.tokens[token] = number
        self.reply(
            200,
            {
                "access_token": token,
                "token_type": "Bearer",
                "scope": "all-apis",
                "expires_in": self.mock.options.token_lifetime,
            },
        )

    def handle_directory(self, target: str) -> None:
        local = self.mock.volume_path(target)
        if local is None:
            self.error(
                404,
                "NOT_FOUND",
                f"The volume of '{target}' does not exist.",
            )
            return
        if local.is_file():
            self.error(409, "RESOURCE_CONFLICT", f"'{target}' is a file.")
            return
        local.mkdir(parents=True, exist_ok=True)
        self.reply(204, None)

    def handle_upload(
        self, target: str, query: dict[str, list[str]], body: bytes
    ) -> None:
        assert self.headers.get("Content-Length") is not None, "missing Content-Length"
        local = self.mock.volume_path(target)
        if local is None:
            self.error(404, "NOT_FOUND", f"The volume of '{target}' does not exist.")
            return
        overwrite = query.get("overwrite", ["true"])[0] == "true"
        if local.exists() and not overwrite:
            self.error(409, "ALREADY_EXISTS", f"The file '{target}' already exists.")
            return
        assert local.parent.is_dir()
        assert re.fullmatch("tenzir-[0-9a-f-]{36}", local.parent.name)
        if "/reject-upload/" in target and self.mock.uploads:
            self.error(403, "PERMISSION_DENIED", "Upload rejected")
            return
        local.write_bytes(body)
        with self.mock.lock:
            self.mock.uploads.append(dict(self.headers.items()))
        self.reply(204, None)

    def handle_delete(self, target: str) -> None:
        local = self.mock.volume_path(target)
        if local is None or not local.is_file():
            self.error(404, "NOT_FOUND", f"The file '{target}' does not exist.")
            return
        local.unlink()
        self.reply(204, None)

    def handle_statement(self, body: bytes) -> None:
        assert self.headers.get("Content-Type") == "application/json"
        request = json.loads(body)
        statement = request.get("statement")
        warehouse = request.get("warehouse_id")
        if not isinstance(statement, str) or not isinstance(warehouse, str):
            self.error(
                400,
                "INVALID_PARAMETER_VALUE",
                "statement and warehouse_id are required",
            )
            return
        wait_timeout = request.get("wait_timeout", "10s")
        assert wait_timeout == "0s"
        if not _WAIT_TIMEOUT.match(wait_timeout):
            self.error(
                400,
                "INVALID_PARAMETER_VALUE",
                "wait_timeout must be 0s or between 5s and 50s",
            )
            return
        if request.get("on_wait_timeout", "CONTINUE") not in ("CONTINUE", "CANCEL"):
            self.error(400, "INVALID_PARAMETER_VALUE", "invalid on_wait_timeout")
            return
        if (
            request.get("format", "JSON_ARRAY") != "JSON_ARRAY"
            or request.get("disposition", "INLINE") != "INLINE"
        ):
            self.error(400, "INVALID_PARAMETER_VALUE", "unsupported format")
            return
        if warehouse != WAREHOUSE_ID:
            self.error(
                404,
                "RESOURCE_DOES_NOT_EXIST",
                f"SQL warehouse {warehouse} does not exist.",
            )
            return
        table = _statement_table(statement)
        with self.mock.lock:
            key = f"{table}/{statement.split(' ')[0]}"
            attempt = self.mock.attempts.get(key, 0) + 1
            self.mock.attempts[key] = attempt
        if table == "busy" and statement.startswith("COPY") and attempt == 1:
            self.error(
                429,
                "REQUEST_LIMIT_EXCEEDED",
                "Too many requests. Please wait a moment and try again.",
                **{"Retry-After": "1"},
            )
            return
        with self.mock.lock:
            self.mock.statements.append(_normalize(statement))
            statement_id = f"01f0-{next(self.mock.statement_counter):04d}"
        if table == "slow_submit":
            if self.mock.stalled_at is None:
                self.mock.stalled_at = time.monotonic()
            time.sleep(12)
        if table == "stuck" and statement.startswith("COPY"):
            with self.mock.lock:
                self.mock.pending[statement_id] = {
                    "statement": statement,
                    "polls": 0,
                    "stuck": True,
                }
            self.reply(
                200, {"statement_id": statement_id, "status": {"state": "RUNNING"}}
            )
            return
        authorization = self.headers.get("Authorization", "")
        echo_oauth = table == "echo" and authorization.startswith("Bearer oauth-token-")
        if table == "echo_id":
            # Never send this value back in a poll or cancellation URL.
            self.reply(
                200, {"statement_id": BASIC_PAYLOAD, "status": {"state": "PENDING"}}
            )
            return
        if table in ("slow", "mismatched") or echo_oauth:
            with self.mock.lock:
                self.mock.pending[statement_id] = {
                    "statement": statement,
                    "polls": 0,
                }
                if echo_oauth:
                    self.mock.pending[statement_id]["authorization"] = authorization
            self.reply(
                200, {"statement_id": statement_id, "status": {"state": "PENDING"}}
            )
            return
        if table == "echo" and statement.startswith("COPY"):
            self.reply(
                200,
                {
                    "statement_id": statement_id,
                    "status": {
                        "state": "FAILED",
                        "error": {
                            "error_code": "BAD_REQUEST",
                            "message": f"rejected request with {authorization}",
                        },
                    },
                },
            )
            return
        self.reply(200, self.run(statement_id, statement, table, attempt))

    def handle_poll(self, statement_id: str) -> None:
        with self.mock.lock:
            pending = self.mock.pending.get(statement_id)
            if pending is not None:
                pending["polls"] += 1
                polls = pending["polls"]
        if pending is None:
            self.error(
                404,
                "RESOURCE_DOES_NOT_EXIST",
                f"Statement {statement_id} does not exist.",
            )
            return
        if _statement_table(pending["statement"]) == "mismatched":
            self.reply(
                200, {"statement_id": "unrelated", "status": {"state": "SUCCEEDED"}}
            )
            return
        if pending.get("stuck"):
            # Poll and cancel calls both outlive the test deadline.
            if self.mock.stalled_at is None:
                self.mock.stalled_at = time.monotonic()
            (self.mock.root / "polling").touch()
            time.sleep(12)
        if pending.get("canceled"):
            self.reply(
                200, {"statement_id": statement_id, "status": {"state": "CANCELED"}}
            )
            return
        if polls == 1 and "authorization" in pending:
            pending["first_poll"] = self.headers["Authorization"].removeprefix(
                "Bearer "
            )
        if polls == 1 or pending.get("stuck"):
            self.reply(
                200, {"statement_id": statement_id, "status": {"state": "RUNNING"}}
            )
            return
        with self.mock.lock:
            del self.mock.pending[statement_id]
        statement = pending["statement"]
        if _statement_table(statement) == "echo":
            # Reflect the submission and both poll credentials after two refreshes.
            token = self.headers["Authorization"].removeprefix("Bearer ")
            self.reply(
                200,
                {
                    "statement_id": statement_id,
                    "status": {
                        "state": "FAILED",
                        "sql_state": CLIENT_SECRET,
                        "error": {
                            "error_code": pending["first_poll"],
                            "message": f"rejected {pending['authorization']} on poll with {token}",
                        },
                    },
                },
            )
            return
        self.reply(
            200, self.run(statement_id, statement, _statement_table(statement), 1)
        )

    def handle_cancel(self, statement_id: str) -> None:
        with self.mock.lock:
            pending = self.mock.pending.get(statement_id)
            if pending is not None and not pending.get("canceled"):
                pending["canceled"] = True
                self.mock.canceled.append(statement_id)
        if pending is None:
            self.error(
                404,
                "RESOURCE_DOES_NOT_EXIST",
                f"Statement {statement_id} does not exist.",
            )
            return
        if pending.get("stuck"):
            (self.mock.root / "canceling").touch()
            time.sleep(12)
        self.reply(200, {})

    def run(
        self, statement_id: str, statement: str, table: str, attempt: int
    ) -> dict[str, Any]:
        with self.mock.lock:
            try:
                result = self.mock.execute(statement)
            except StatementError as error:
                return {
                    "statement_id": statement_id,
                    "status": {
                        "state": "FAILED",
                        "error": {
                            "error_code": error.error_code,
                            "message": error.message,
                        },
                        "sql_state": error.sql_state,
                    },
                }
        if table == "flaky" and statement.startswith("COPY") and attempt == 1:
            # The statement committed, but the client learns otherwise.
            return {
                "statement_id": statement_id,
                "status": {
                    "state": "FAILED",
                    "error": {
                        "error_code": "TEMPORARILY_UNAVAILABLE",
                        "message": "The service is temporarily unavailable.",
                    },
                },
            }
        response: dict[str, Any] = {
            "statement_id": statement_id,
            "status": {"state": "SUCCEEDED"},
        }
        if result is not None:
            response["manifest"] = {
                "format": "JSON_ARRAY",
                "schema": {
                    "column_count": len(result["columns"]),
                    "columns": [
                        {"name": name, "type_name": "LONG", "position": i}
                        for i, name in enumerate(result["columns"])
                    ],
                },
                "total_chunk_count": 1,
                "total_row_count": 1,
                "truncated": False,
            }
            response["result"] = {
                "chunk_index": 0,
                "row_offset": 0,
                "row_count": 1,
                "data_array": [result["row"]],
            }
        return response

    def log_message(self, *_: object) -> None:
        pass


@fixture(name="databricks", options=Options, assertions=Assertions)
def run() -> FixtureHandle:
    duckdb = shutil.which("duckdb")
    if duckdb is None:
        raise FixtureUnavailable(
            "The databricks fixture requires the `duckdb` CLI on the PATH."
        )
    options = current_options("databricks")
    assert isinstance(options, Options)
    directory = tempfile.TemporaryDirectory(prefix="tenzir-test-databricks-")
    root = Path(directory.name).resolve()
    server = Server(options, root, duckdb)
    thread = start_http_server(server)
    env = {
        "DATABRICKS_WORKSPACE": f"http://127.0.0.1:{server.server_port}",
        "DATABRICKS_ROOT": str(root),
        "DATABRICKS_TOKEN": TOKEN,
        "DATABRICKS_CLIENT_ID": CLIENT_ID,
        "DATABRICKS_CLIENT_SECRET": CLIENT_SECRET,
        "DATABRICKS_WAREHOUSE_ID": WAREHOUSE_ID,
    }

    def assert_test(*, assertions: Assertions | dict[str, Any], **_: Any) -> None:
        assert not server.failures, server.failures
        if isinstance(assertions, dict):
            assertions = Assertions(**assertions)
        if assertions.rows is not None:
            actual = {name: table["rows"] for name, table in server.tables.items()}
            for name, rows in assertions.rows.items():
                assert actual.get(name) == rows, (name, actual)
        if assertions.staged_files == 0:
            assert not list((root / "volumes").rglob("tenzir-*"))
        if assertions.staged_files is not None:
            staged = [p for p in (root / "volumes").rglob("*") if p.is_file()]
            assert len(staged) == assertions.staged_files, staged
        if assertions.metadata_reads is not None:
            assert server.metadata_reads == assertions.metadata_reads, (
                server.metadata_reads
            )
        if assertions.creates is not None:
            creates = sum(stmt.startswith("CREATE") for stmt in server.statements)
            assert creates == assertions.creates, server.statements
        if assertions.statements is not None:
            assert server.statements == assertions.statements, server.statements
        if assertions.token_requests is not None:
            assert server.token_requests == assertions.token_requests, (
                server.token_requests
            )
        if assertions.min_token_requests is not None:
            assert server.token_requests >= assertions.min_token_requests, (
                server.token_requests
            )
        if assertions.uploads is not None:
            assert len(server.uploads) == assertions.uploads, server.uploads
        if assertions.max_stall_seconds is not None:
            assert server.stalled_at is not None, "no stalled request"
            elapsed = time.monotonic() - server.stalled_at
            assert elapsed < assertions.max_stall_seconds, elapsed
        if assertions.canceled is not None:
            assert len(server.canceled) == assertions.canceled, server.canceled
        for name, value in assertions.upload_headers.items():
            for headers in server.uploads:
                lowered = {k.lower(): v for k, v in headers.items()}
                assert lowered.get(name.lower()) == value, (name, headers)

    def teardown() -> None:
        server.shutdown()
        thread.join(timeout=2)
        server.server_close()
        directory.cleanup()
        assert not server.failures, server.failures

    return FixtureHandle(
        env=env,
        teardown=teardown,
        hooks={"assert_test": assert_test},
    )
