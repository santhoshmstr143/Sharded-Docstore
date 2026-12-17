"""Shared plumbing for the ``docstore`` CLI: output modes, tables, colors, exit codes,
error mapping and input validation.

Output contract:
  * ``--output json``  -> machine-readable JSON on stdout (the raw API response where
    one exists), nothing else on stdout.
  * ``--output table`` -> human-readable tables / messages.
  * ``--output auto``  (default) -> ``table`` on a terminal, ``json`` when piped.
Diagnostics, progress bars and errors always go to stderr.
"""

from __future__ import annotations

import json
import os
import socket
import sys
import time
from collections.abc import Callable, Sequence
from pathlib import Path
from typing import Any, NoReturn

import click
import httpx

from docstore.client.client import (
    AuthenticationError,
    DocStoreClient,
    DocStoreClientError,
    DuplicateKeyError,
    FencedError,
    InvalidQueryError,
    NotFoundError,
    OutcomeUnknownError,
    OutOfRangeError,
    ReplicationUnavailableError,
    normalize_node_url,
)
from docstore.common.models import DOC_ID_MAX, DOC_ID_MIN

# ── Exit codes ────────────────────────────────────────────────────────────────

EXIT_OK = 0
EXIT_ERROR = 1  # unclassified server / client error
EXIT_NOT_FOUND = 2  # document / migration does not exist
EXIT_CONFLICT = 3  # duplicate key, stale term/epoch, migration overlap
EXIT_AUTH = 4  # bad API key / admin token
EXIT_INVALID = 5  # server rejected the request (invalid query, out of range, validation)
EXIT_UNAVAILABLE = 6  # cannot reach service, replication unavailable, server busy
EXIT_OUTCOME_UNKNOWN = 7  # write may or may not have committed: retry with --request-id
EXIT_PARTIAL = 8  # bulk operation finished with some failures
EXIT_OP_FAILED = 9  # migration aborted/failed, failover refused, demo step failed
EXIT_UNHEALTHY = 10  # health / doctor / replication check found a problem
EXIT_USAGE = 64  # bad command line or local input (EX_USAGE)
EXIT_TIMEOUT = 124  # watch / wait timed out
EXIT_INTERRUPTED = 130  # Ctrl-C

EXIT_CODES_HELP = """\b
Exit codes:
   0 success                     6 service unavailable / network
   1 other error                 7 outcome unknown (retry with --request-id)
   2 not found                   8 partial failure (bulk-load)
   3 conflict (duplicate/stale)  9 operation failed (migration, failover, demo)
   4 authentication failed      10 unhealthy (health, doctor, replication --check)
   5 invalid request            64 usage error / invalid input
 124 timed out                 130 interrupted"""

_UNAVAILABLE_CODES = {"REPLICATION_UNAVAILABLE", "SERVER_BUSY", "RANGE_PAUSED", "NODE_NOT_READY"}
_INVALID_CODES = {"OUT_OF_RANGE", "VALIDATION_ERROR", "DOC_TOO_LARGE", "BODY_TOO_LARGE"}
_CONFLICT_CODES = {"MIGRATION_CONFLICT", "REQUEST_ID_REUSED", "FAILOVER_IN_PROGRESS"}


class CLIUsageError(click.UsageError):
    """Invalid command-line input detected before any request is sent."""

    exit_code = EXIT_USAGE


# ── Context ───────────────────────────────────────────────────────────────────


def get_obj(ctx: click.Context) -> dict[str, Any]:
    obj = ctx.find_root().obj
    assert isinstance(obj, dict)
    return obj


def get_client(ctx: click.Context) -> DocStoreClient:
    client = get_obj(ctx)["client"]
    assert isinstance(client, DocStoreClient)
    return client


def output_mode(ctx: click.Context) -> str:
    mode = get_obj(ctx).get("output", "auto")
    if mode == "auto":
        return "table" if sys.stdout.isatty() else "json"
    return str(mode)


def is_json(ctx: click.Context) -> bool:
    return output_mode(ctx) == "json"


def is_verbose(ctx: click.Context) -> bool:
    return bool(get_obj(ctx).get("verbose"))


def node_url(ctx: click.Context, addr: str) -> str:
    """Map a shard-map node address to a URL reachable from this machine.

    Shard maps hold in-cluster names (``shard0-primary:8200``). ``--node-host`` (or
    ``DOCSTORE_NODE_HOST``) replaces the host part; otherwise a name that does not
    resolve here falls back to 127.0.0.1 (the Docker cluster publishes the shard
    ports on loopback).
    """
    url = normalize_node_url(addr)
    scheme, rest = url.split("://", 1)
    host, _, port = rest.partition(":")
    override = get_obj(ctx).get("node_host")
    if override:
        host = override
    else:
        try:
            socket.getaddrinfo(host, None)
        except OSError:
            host = "127.0.0.1"
    return f"{scheme}://{host}:{port}" if port else f"{scheme}://{host}"


# ── Messages ──────────────────────────────────────────────────────────────────


def _err(msg: str) -> None:
    click.echo(msg, err=True)


def success(msg: str) -> None:
    _err(click.style("✔ ", fg="green", bold=True) + msg)


def warn(msg: str) -> None:
    _err(click.style("⚠ ", fg="yellow", bold=True) + click.style(msg, fg="yellow"))


def error(msg: str) -> None:
    _err(click.style("✖ ", fg="red", bold=True) + click.style(msg, fg="red"))


def info(msg: str) -> None:
    _err(click.style("> ", fg="cyan") + msg)


def debug(ctx: click.Context, msg: str) -> None:
    if is_verbose(ctx):
        _err(click.style(f"[debug] {msg}", dim=True))


def emit_json(data: Any) -> None:
    """Print formatted JSON to stdout."""
    click.echo(json.dumps(data, indent=2, sort_keys=True, default=str))


def emit(ctx: click.Context, data: Any, render: Callable[[Any], None] | None = None) -> None:
    """JSON in json mode, otherwise ``render(data)`` (or pretty JSON)."""
    if is_json(ctx) or render is None:
        emit_json(data)
    else:
        render(data)


# ── Tables ────────────────────────────────────────────────────────────────────

Cell = Any  # str | (str, color)


def _cell(c: Cell) -> tuple[str, str | None]:
    if isinstance(c, tuple):
        return str(c[0]), c[1]
    return ("" if c is None else str(c)), None


def table(headers: Sequence[str], rows: Sequence[Sequence[Cell]], title: str | None = None) -> None:
    """Render an aligned text table on stdout. Cells may be ``(text, color)``."""
    cells = [[_cell(c) for c in row] for row in rows]
    widths = [len(h) for h in headers]
    for row in cells:
        for i, (text, _) in enumerate(row):
            widths[i] = max(widths[i], len(text))
    if title:
        click.echo(click.style(title, bold=True))
    click.echo(
        "  ".join(
            click.style(h.upper().ljust(widths[i]), bold=True) for i, h in enumerate(headers)
        ).rstrip()
    )
    click.echo("  ".join("─" * w for w in widths))
    for row in cells:
        parts = []
        for i, (text, color) in enumerate(row):
            padded = text.ljust(widths[i])
            parts.append(click.style(padded, fg=color) if color else padded)
        click.echo("  ".join(parts).rstrip())
    if not rows:
        click.echo(click.style("(no rows)", dim=True))


def kv(pairs: Sequence[tuple[str, Any]], title: str | None = None) -> None:
    """Render key/value pairs."""
    if title:
        click.echo(click.style(title, bold=True))
    width = max((len(k) for k, _ in pairs), default=0)
    for k, v in pairs:
        text, color = _cell(v)
        click.echo(f"  {k.ljust(width)}  " + (click.style(text, fg=color) if color else text))


def state_color(state: str | None) -> str | None:
    s = (state or "").upper()
    if s in {"SYNCED", "DONE", "OK", "PASS", "PRIMARY", "TRUE", "HEALTHY"}:
        return "green"
    if s in {"DOWN", "ABORTED", "FAIL", "UNREACHABLE", "ERROR", "FAILED"}:
        return "red"
    return "yellow"


def short_range(start: int, end: int) -> str:
    return f"[{start}, {end})"


# ── Errors → exit codes ───────────────────────────────────────────────────────


def exit_code_for(exc: BaseException) -> int:
    if isinstance(exc, NotFoundError):
        return EXIT_NOT_FOUND
    if isinstance(exc, (DuplicateKeyError, FencedError)):
        return EXIT_CONFLICT
    if isinstance(exc, AuthenticationError):
        return EXIT_AUTH
    if isinstance(exc, (InvalidQueryError, OutOfRangeError)):
        return EXIT_INVALID
    if isinstance(exc, OutcomeUnknownError):
        return EXIT_OUTCOME_UNKNOWN
    if isinstance(exc, ReplicationUnavailableError):
        return EXIT_UNAVAILABLE
    if isinstance(exc, DocStoreClientError):
        code = exc.error_code or ""
        if code in _UNAVAILABLE_CODES or exc.status_code == 503:
            return EXIT_UNAVAILABLE
        if code in _INVALID_CODES or exc.status_code in (400, 413, 422):
            return EXIT_INVALID
        if code in _CONFLICT_CODES or exc.status_code == 409:
            return EXIT_CONFLICT
        if code in {"MIGRATION_FAILED", "FAILOVER_FAILED"}:
            return EXIT_OP_FAILED
        if exc.status_code is None:  # transport-level failure
            return EXIT_UNAVAILABLE
    return EXIT_ERROR


_HINTS = {
    EXIT_AUTH: "check CLIENT_API_KEY / ADMIN_TOKEN (or pass --api-key / --admin-token, "
    "or --env-file .env)",
    EXIT_UNAVAILABLE: "is the cluster running? try `docstore cluster health` or `docstore doctor`",
}


# More specific than the per-exit-code hints: keyed by the server's error code.
_CODE_HINTS = {
    "REPLICATION_UNAVAILABLE": "the shard's follower is not SYNCED, so writes are refused to avoid "
    "losing data; reads still work. Writes resume once the follower rejoins "
    "(watch `docstore cluster status`)",
    "NOT_PRIMARY": "a failover is in progress; retry in a few seconds",
    "LEASE_EXPIRED": "a failover is in progress; retry in a few seconds",
    "SHARD_UNAVAILABLE": "the shard's primary is unreachable; a failover should follow within "
    "seconds (watch `docstore cluster status`)",
}


def fail(exc: BaseException) -> NoReturn:
    """Print a clean error message to stderr and exit with a semantic exit code."""
    if isinstance(exc, click.ClickException):
        raise exc
    code = exit_code_for(exc)
    rid = getattr(exc, "request_id", None)
    if rid and isinstance(exc, DocStoreClientError):
        # Without this id an OUTCOME_UNKNOWN write cannot be retried idempotently.
        _err(f"request_id: {rid} (retry with --request-id {rid})")
    if isinstance(exc, AuthenticationError):
        error(f"Error: Authentication failed: {exc.message}")
    elif isinstance(exc, DocStoreClientError):
        label = exc.error_code or {
            EXIT_NOT_FOUND: "NOT_FOUND",
            EXIT_CONFLICT: "DUPLICATE_KEY",
            EXIT_INVALID: "INVALID_QUERY",
        }.get(code, "")
        status = f" [{exc.status_code}]" if exc.status_code else ""
        error(
            f"Error: {exc.message} ({label}){status}" if label else f"Error: {exc.message}{status}"
        )
    else:
        error(f"Error: {exc}")
    hint = _CODE_HINTS.get(getattr(exc, "error_code", None) or "") or _HINTS.get(code)
    if hint:
        _err(click.style(f"  hint: {hint}", dim=True))
    sys.exit(code)


# ── Input helpers ─────────────────────────────────────────────────────────────


def parse_json(text: str, what: str) -> Any:
    try:
        return json.loads(text)
    except json.JSONDecodeError as exc:
        raise CLIUsageError(
            f"{what} is not valid JSON: {exc.msg} (line {exc.lineno}, column {exc.colno})"
        ) from exc


def read_json_file(path: str, what: str) -> Any:
    try:
        text = sys.stdin.read() if path == "-" else Path(path).read_text(encoding="utf-8")
    except OSError as exc:
        raise CLIUsageError(f"cannot read {what} {path!r}: {exc.strerror}") from exc
    return parse_json(text, f"{what} {path!r}")


def validate_doc_id(value: Any, what: str = "doc_id") -> int:
    if isinstance(value, bool) or not isinstance(value, int):
        raise CLIUsageError(f"{what} must be an integer, got {json.dumps(value)}")
    if value < DOC_ID_MIN or value > DOC_ID_MAX:
        raise CLIUsageError(f"{what} must be in [{DOC_ID_MIN}, {DOC_ID_MAX}], got {value}")
    return value


def load_document(doc: str | None, file: str | None) -> dict[str, Any]:
    if doc is not None and file is not None:
        raise CLIUsageError("use either --doc or --file, not both")
    if file is not None:
        payload = read_json_file(file, "document file")
    elif doc is not None:
        payload = parse_json(doc, "--doc")
    else:
        raise CLIUsageError("Must specify either --doc or --file.")
    if not isinstance(payload, dict):
        raise CLIUsageError(f"document must be a JSON object, got {type(payload).__name__}")
    return payload


DOC_ID_TYPE = click.IntRange(DOC_ID_MIN, DOC_ID_MAX)


# ── HTTP verbosity ────────────────────────────────────────────────────────────


def make_http_client(timeout_s: float, verbose: bool) -> httpx.Client:
    """httpx client that logs every request/response line to stderr when verbose."""
    if not verbose:
        return httpx.Client(timeout=timeout_s)

    def _req(request: httpx.Request) -> None:
        request.extensions["docstore_t0"] = time.monotonic()
        _err(click.style(f"[http] → {request.method} {request.url}", dim=True))

    def _resp(response: httpx.Response) -> None:
        t0 = response.request.extensions.get("docstore_t0", time.monotonic())
        ms = (time.monotonic() - t0) * 1000
        _err(
            click.style(
                f"[http] ← {response.status_code} {response.request.method} "
                f"{response.request.url.path} ({ms:.1f} ms)",
                dim=True,
            )
        )

    return httpx.Client(timeout=timeout_s, event_hooks={"request": [_req], "response": [_resp]})


def load_env_file(path: str) -> dict[str, str]:
    """Parse simple KEY=VALUE lines (as written by ``make up``) without exporting them."""
    values: dict[str, str] = {}
    try:
        lines = Path(path).read_text(encoding="utf-8").splitlines()
    except OSError as exc:
        raise CLIUsageError(f"cannot read --env-file {path!r}: {exc.strerror}") from exc
    for line in lines:
        line = line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, _, val = line.partition("=")
        key = key.strip().removeprefix("export ").strip()
        val = val.strip()
        if len(val) >= 2 and val[0] == val[-1] and val[0] in "'\"":
            val = val[1:-1]
        values[key] = val
    return values


def env_or(name: str, file_env: dict[str, str]) -> str | None:
    return os.environ.get(name) or file_env.get(name)


def confirm_or_abort(ctx: click.Context, prompt: str, yes: bool) -> None:
    """Ask for confirmation; refuse to proceed non-interactively without --yes."""
    if yes:
        return
    if not sys.stdin.isatty():
        raise CLIUsageError(f"{prompt} — refusing without confirmation; pass --yes")
    if not click.confirm(click.style(prompt, fg="yellow"), default=False, err=True):
        error("Aborted.")
        sys.exit(EXIT_OP_FAILED)
