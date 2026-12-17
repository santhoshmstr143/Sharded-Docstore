"""Unified command line interface for Sharded-Docstore (``docstore``).

Document commands (insert, get, update, delete, query, bulk-load) live here; cluster
administration (status, shardmap, cluster, replication, failover, migrate, node, doctor)
lives in :mod:`cli_admin`; developer tooling (test, bench, demo) in :mod:`cli_dev`.
Shared plumbing (output modes, tables, exit codes, error mapping) is in :mod:`cli_support`.
"""

from __future__ import annotations

import json
import shutil
import sys
import uuid
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import Any

import click

from docstore.client import cli_admin, cli_dev, cli_menu
from docstore.client.cli_support import (
    DOC_ID_TYPE,
    EXIT_CODES_HELP,
    EXIT_PARTIAL,
    EXIT_USAGE,
    CLIUsageError,
    emit,
    emit_json,
    env_or,
    fail,
    get_client,
    get_obj,
    info,
    is_json,
    load_document,
    load_env_file,
    make_http_client,
    parse_json,
    read_json_file,
    success,
    table,
    validate_doc_id,
    warn,
)
from docstore.client.client import (
    DocStoreClient,
    DocStoreClientError,
    InvalidQueryError,
)
from docstore.common.errors import InvalidQuery
from docstore.common.models import QUERY_LIMIT_MAX, QUERY_SKIP_MAX
from docstore.query.sorter import sort_documents
from docstore.query.validator import validate_query_filter

# ── Root group ────────────────────────────────────────────────────────────────


class DocstoreGroup(click.Group):
    """Click group whose usage errors (bad flags, unknown commands) exit with 64."""

    def parse_args(self, ctx: click.Context, args: list[str]) -> list[str]:
        try:
            return super().parse_args(ctx, args)
        except click.UsageError as exc:
            exc.exit_code = EXIT_USAGE  # type: ignore[misc]  # click declares a ClassVar
            raise

    def invoke(self, ctx: click.Context) -> Any:
        try:
            return super().invoke(ctx)
        except click.UsageError as exc:
            exc.exit_code = EXIT_USAGE  # type: ignore[misc]  # click declares a ClassVar
            raise


_REQUEST_ID_OPTION = click.option(
    "--request-id",
    type=str,
    default=None,
    help="Idempotency key. Reuse the id printed after an OUTCOME_UNKNOWN error to retry safely.",
)
_TERM_OPTION = click.option(
    "--term",
    type=click.IntRange(min=0),
    default=None,
    help="Pin the shard term: the primary rejects the write (STALE_TERM) if it differs.",
)
_READ_MODE_OPTION = click.option(
    "--read-mode",
    type=click.Choice(["primary", "follower"], case_sensitive=False),
    default="primary",
    show_default=True,
    help="Replica to read from.",
)


@click.group(cls=DocstoreGroup, epilog=EXIT_CODES_HELP, invoke_without_command=True)
@click.option(
    "--router-url",
    envvar=["ROUTER_URL", "DOCSTORE_ROUTER_URL"],
    default=None,
    help="Router URL [default: http://127.0.0.1:8000]",
)
@click.option(
    "--coordinator-url",
    envvar=["COORDINATOR_URL", "DOCSTORE_COORDINATOR_URL"],
    default=None,
    help="Coordinator URL [default: http://127.0.0.1:8100]",
)
@click.option("--api-key", default=None, help="Client API key [env: CLIENT_API_KEY]")
@click.option("--admin-token", default=None, help="Coordinator admin token [env: ADMIN_TOKEN]")
@click.option(
    "--env-file",
    type=str,
    default=None,
    help="Read CLIENT_API_KEY / ADMIN_TOKEN / URLs from a KEY=VALUE file (e.g. .env).",
)
@click.option(
    "--output",
    "-o",
    type=click.Choice(["auto", "table", "json"], case_sensitive=False),
    default=None,
    help="Output format (auto: table on a terminal, json when piped).",
)
@click.option("--verbose", "-v", is_flag=True, help="Log every HTTP request to stderr.")
@click.option(
    "--timeout",
    type=click.FloatRange(min=0.1),
    default=10.0,
    show_default=True,
    help="HTTP timeout in seconds.",
)
@click.option(
    "--node-host",
    envvar="DOCSTORE_NODE_HOST",
    default=None,
    help="Host to use when contacting shard nodes directly (node status, doctor).",
)
@click.pass_context
def cli(
    ctx: click.Context,
    router_url: str | None,
    coordinator_url: str | None,
    api_key: str | None,
    admin_token: str | None,
    env_file: str | None,
    output: str | None,
    verbose: bool,
    timeout: float,
    node_host: str | None,
) -> None:
    """Sharded-Docstore CLI tool: documents, queries, cluster admin and dev tooling.

    \b
    Run `docstore` with no arguments for an interactive menu.
    \b
    Quick start:
      docstore --env-file .env cluster health
      docstore insert -d '{"doc_id": 1, "name": "a"}'
      docstore query -q '{"name": "a"}' -o table
    """
    ctx.ensure_object(dict)
    obj = ctx.obj
    if output is not None or "output" not in obj:
        obj["output"] = (output or "auto").lower()
    if verbose:
        obj["verbose"] = True
    if node_host:
        obj["node_host"] = node_host
    if "client" not in obj:
        _make_client(
            obj, router_url, coordinator_url, api_key, admin_token, env_file, timeout, verbose
        )
    if ctx.invoked_subcommand is None:
        if sys.stdin.isatty() and sys.stdout.isatty():
            cli_menu.run_menu(ctx)
        else:
            click.echo(ctx.get_help())


def _make_client(
    obj: dict[str, Any],
    router_url: str | None,
    coordinator_url: str | None,
    api_key: str | None,
    admin_token: str | None,
    env_file: str | None,
    timeout: float,
    verbose: bool,
) -> None:

    file_env = load_env_file(env_file) if env_file else {}
    obj["client"] = DocStoreClient(
        router_url=router_url
        or env_or("ROUTER_URL", file_env)
        or env_or("DOCSTORE_ROUTER_URL", file_env),
        coordinator_url=coordinator_url
        or env_or("COORDINATOR_URL", file_env)
        or env_or("DOCSTORE_COORDINATOR_URL", file_env),
        api_key=api_key or env_or("CLIENT_API_KEY", file_env),
        admin_token=admin_token or env_or("ADMIN_TOKEN", file_env),
        timeout_s=timeout,
        http_client=make_http_client(timeout, verbose),
    )


def json_obj(text: str, what: str) -> dict[str, Any]:
    """Parse ``text`` as a JSON object or raise a usage error naming ``what``."""
    value = parse_json(text, what)
    if not isinstance(value, dict):
        raise CLIUsageError(f"{what} must be a JSON object, got {type(value).__name__}")
    return value


# ── Document helpers ──────────────────────────────────────────────────────────


def _meta_line(meta: dict[str, Any] | None) -> str:
    if not meta:
        return ""
    keys = ("served_by", "term", "ownership_epoch", "applied_seq", "replication_lag")
    return " ".join(f"{k}={meta[k]}" for k in keys if meta.get(k) is not None)


def _write_done(ctx: click.Context, verb: str, doc_id: int, result: dict[str, Any]) -> None:
    def render(r: dict[str, Any]) -> None:
        success(f"{verb} doc {doc_id} ({r.get('outcome', 'OK')}, seq={r.get('seq')})")
        line = _meta_line(r.get("meta"))
        if line:
            info(line)
        if r.get("request_id"):
            info(f"request_id={r['request_id']}")

    emit(ctx, result, render)


# ── insert / get / update / delete ────────────────────────────────────────────


@cli.command("insert")
@click.option("--doc", "-d", type=str, help="Document as a JSON object.")
@click.option("--file", "-f", type=str, help="JSON file with the document ('-' for stdin).")
@_REQUEST_ID_OPTION
@_TERM_OPTION
@click.pass_context
def insert_cmd(
    ctx: click.Context,
    doc: str | None,
    file: str | None,
    request_id: str | None,
    term: int | None,
) -> None:
    """Insert a new document (must contain an integer doc_id)."""
    payload = load_document(doc, file)
    if "doc_id" not in payload:
        raise CLIUsageError("document must contain an integer 'doc_id'")
    doc_id = validate_doc_id(payload["doc_id"])
    try:
        result = get_client(ctx).insert(payload, request_id=request_id, term=term)
    except Exception as exc:
        fail(exc)
    _write_done(ctx, "Inserted", doc_id, result)


@cli.command("get")
@click.argument("doc_id", type=DOC_ID_TYPE)
@_READ_MODE_OPTION
@click.pass_context
def get_cmd(ctx: click.Context, doc_id: int, read_mode: str) -> None:
    """Fetch a document by DOC_ID."""
    try:
        result = get_client(ctx).get(doc_id, read_mode=read_mode.lower())
    except Exception as exc:
        fail(exc)

    def render(r: dict[str, Any]) -> None:
        click.echo(json.dumps(r.get("document", r), indent=2, sort_keys=True, default=str))
        line = _meta_line(r.get("meta"))
        if line:
            info(line)

    emit(ctx, result, render)


@cli.command("update")
@click.argument("doc_id", type=DOC_ID_TYPE)
@click.option("--doc", "-d", type=str, help="Replacement document as a JSON object.")
@click.option("--file", "-f", type=str, help="JSON file with the document ('-' for stdin).")
@_REQUEST_ID_OPTION
@_TERM_OPTION
@click.pass_context
def update_cmd(
    ctx: click.Context,
    doc_id: int,
    doc: str | None,
    file: str | None,
    request_id: str | None,
    term: int | None,
) -> None:
    """Replace the document DOC_ID (doc_id in the body is optional)."""
    payload = load_document(doc, file)
    if "doc_id" in payload and payload["doc_id"] != doc_id:
        raise CLIUsageError(
            f"document doc_id {json.dumps(payload['doc_id'])} does not match DOC_ID {doc_id}"
        )
    payload = {"doc_id": doc_id, **payload}
    try:
        result = get_client(ctx).update(doc_id, payload, request_id=request_id, term=term)
    except Exception as exc:
        fail(exc)
    _write_done(ctx, "Updated", doc_id, result)


@cli.command("delete")
@click.argument("doc_id", type=DOC_ID_TYPE)
@_REQUEST_ID_OPTION
@_TERM_OPTION
@click.pass_context
def delete_cmd(ctx: click.Context, doc_id: int, request_id: str | None, term: int | None) -> None:
    """Delete the document DOC_ID."""
    try:
        result = get_client(ctx).delete(doc_id, request_id=request_id, term=term)
    except Exception as exc:
        fail(exc)
    _write_done(ctx, "Deleted", doc_id, result)


# ── query ─────────────────────────────────────────────────────────────────────


def query_all(
    client: DocStoreClient,
    filt: dict[str, Any],
    sort_field: str | None,
    sort_dir: str,
    read_mode: str,
    *,
    page_size: int = QUERY_LIMIT_MAX,
) -> tuple[list[dict[str, Any]], int, int]:
    """Fetch every matching document using a doc_id cursor (no skip limit).

    Returns ``(documents, total, pages)``. Results are sorted locally when a sort other
    than ascending doc_id is requested.
    """
    docs: list[dict[str, Any]] = []
    pages = 0
    last: int | None = None
    while True:
        if last is None:
            f = filt
        else:
            cursor = {"doc_id": {"$gt": last}}
            f = {"$and": [filt, cursor]} if filt else cursor
        res = client.query(
            f, sort_field="doc_id", sort_dir="asc", limit=page_size, read_mode=read_mode
        )
        page = res.get("documents", [])
        pages += 1
        docs.extend(page)
        if len(page) < page_size:
            break
        last = page[-1]["doc_id"]
    if (sort_field and sort_field != "doc_id") or sort_dir == "desc":
        docs = sort_documents(docs, sort_field or "doc_id", sort_dir)
    return docs, len(docs), pages


def _project(docs: list[dict[str, Any]], fields: list[str] | None) -> list[dict[str, Any]]:
    if not fields:
        return docs
    keep = ["doc_id", *[f for f in fields if f != "doc_id"]]
    return [{k: d[k] for k in keep if k in d} for d in docs]


def _doc_table(docs: list[dict[str, Any]], fields: list[str] | None) -> None:
    if fields:
        cols = ["doc_id", *[f for f in fields if f != "doc_id"]]
    else:
        cols = ["doc_id"]
        for d in docs:
            cols.extend(k for k in d if k not in cols)

    def cell(v: Any) -> str:
        if v is None:
            return ""
        return v if isinstance(v, str) else json.dumps(v, default=str)

    rows = [[cell(d.get(c)) for c in cols] for d in docs]
    term_width = shutil.get_terminal_size((120, 24)).columns
    widths = [max([len(c), *(len(r[i]) for r in rows)]) for i, c in enumerate(cols)]
    if fields or sum(widths) + 2 * len(cols) <= term_width:
        table(cols, rows)
        return

    # Too many / too wide columns (mixed schemas): one line per document instead.
    id_width = max([6, *(len(str(d.get("doc_id"))) for d in docs)])
    room = max(20, term_width - id_width - 2)

    def body(d: dict[str, Any]) -> str:
        text = json.dumps({k: v for k, v in d.items() if k != "doc_id"}, default=str)
        return text if len(text) <= room else text[: room - 1] + "…"

    table(["doc_id", "document"], [[str(d.get("doc_id")), body(d)] for d in docs])


@cli.command("query")
@click.option("--filter", "-q", "filter_expr", default="{}", help="Filter expression (JSON).")
@click.option("--sort-field", "-s", default=None, help="Field to sort by.")
@click.option("--sort-dir", type=click.Choice(["asc", "desc"], case_sensitive=False), default="asc")
@click.option("--skip", type=click.IntRange(0, QUERY_SKIP_MAX), default=None, help="[default: 0]")
@click.option(
    "--limit", type=click.IntRange(1, QUERY_LIMIT_MAX), default=None, help="[default: 100]"
)
@click.option("--page", type=click.IntRange(min=1), default=None, help="1-based page number.")
@click.option(
    "--page-size", type=click.IntRange(1, QUERY_LIMIT_MAX), default=None, help="[default: 20]"
)
@click.option("--all", "fetch_all", is_flag=True, help="Fetch every match (doc_id cursor).")
@click.option("--count", is_flag=True, help="Only print the number of matching documents.")
@click.option("--fields", default=None, help="Comma-separated fields to show (doc_id always).")
@_READ_MODE_OPTION
@click.pass_context
def query_cmd(
    ctx: click.Context,
    filter_expr: str,
    sort_field: str | None,
    sort_dir: str,
    skip: int | None,
    limit: int | None,
    page: int | None,
    page_size: int | None,
    fetch_all: bool,
    count: bool,
    fields: str | None,
    read_mode: str,
) -> None:
    """Query documents across all shards with a Mongo-style filter.

    \b
    Examples:
      docstore query -q '{"age": {"$gte": 30}}' -s age --sort-dir desc --limit 10
      docstore query -q '{"city": "Pune"}' --page 2 --page-size 20
      docstore query -q '{"active": true}' --count
      docstore query --all --fields name,age
    """
    filt = json_obj(filter_expr, "--filter")
    if page is not None and (skip is not None or limit is not None):
        raise CLIUsageError("--page cannot be combined with --skip/--limit")
    if page_size is not None and page is None:
        raise CLIUsageError("--page-size requires --page")
    if fetch_all and (skip is not None or limit is not None or page is not None or count):
        raise CLIUsageError("--all cannot be combined with --skip/--limit/--page/--count")
    field_list = [f.strip() for f in fields.split(",") if f.strip()] if fields else None
    sort_dir = sort_dir.lower()
    read_mode = read_mode.lower()

    try:
        validate_query_filter(filt)
    except InvalidQuery as exc:
        fail(InvalidQueryError(str(exc), None, "INVALID_QUERY"))

    client = get_client(ctx)
    try:
        if count:
            res = client.query(filt, limit=1, read_mode=read_mode)
            total = res.get("total", len(res.get("documents", [])))
            emit(ctx, {"total": total}, lambda d: click.echo(d["total"]))
            return
        if fetch_all:
            docs, total, pages = query_all(client, filt, sort_field, sort_dir, read_mode)
            out = {"documents": _project(docs, field_list), "total": total, "pages": pages}

            def render_all(d: dict[str, Any]) -> None:
                _doc_table(d["documents"], field_list)
                info(f"{d['total']} document(s) fetched in {d['pages']} page(s)")

            emit(ctx, out, render_all)
            return
        if page is not None:
            size = page_size or 20
            skip, limit = (page - 1) * size, size
            sort_field = sort_field or "doc_id"  # stable pages need a deterministic order
        skip = skip or 0
        limit = limit or 100
        res = client.query(
            filt,
            sort_field=sort_field,
            sort_dir=sort_dir,
            skip=skip,
            limit=limit,
            read_mode=read_mode,
        )
    except Exception as exc:
        fail(exc)

    res = {**res, "documents": _project(res.get("documents", []), field_list)}

    def render(d: dict[str, Any]) -> None:
        _doc_table(d["documents"], field_list)
        total = d.get("total")
        of = f" of {total} matching" if total is not None else ""
        info(f"{len(d['documents'])} document(s) (skip={skip}, limit={limit}){of}")
        line = _meta_line(d.get("meta"))
        if line:
            info(line)

    emit(ctx, res, render)


# ── bulk-load ─────────────────────────────────────────────────────────────────


def _parse_bulk(text: str, fmt: str, source: str) -> list[Any]:
    if fmt == "auto":
        fmt = "json" if text.lstrip().startswith("[") else "ndjson"
    if fmt == "json":
        data = parse_json(text, f"bulk file {source!r}")
        if not isinstance(data, list):
            raise CLIUsageError(f"bulk file {source!r} must contain a JSON array of documents")
        return data
    items: list[Any] = []
    for n, line in enumerate(text.splitlines(), start=1):
        if not line.strip():
            continue
        try:
            items.append(json.loads(line))
        except json.JSONDecodeError as exc:
            raise CLIUsageError(
                f"bulk file {source!r} line {n}: not valid JSON ({exc.msg})"
            ) from exc
    return items


def _load_one(client: DocStoreClient, index: int, doc: Any, rid: str) -> dict[str, Any] | None:
    """Insert one document; return a failure record or None on success."""
    did = doc.get("doc_id") if isinstance(doc, dict) else None
    base = {"index": index, "doc_id": did, "request_id": rid, "document": doc}
    if not isinstance(doc, dict):
        return {**base, "error_code": "INVALID_DOCUMENT", "error": "not a JSON object"}
    try:
        validate_doc_id(did)
    except click.UsageError as exc:
        return {**base, "error_code": "INVALID_DOCUMENT", "error": exc.message}
    try:
        client.insert(doc, request_id=rid)
    except DocStoreClientError as exc:
        return {**base, "error_code": exc.error_code or type(exc).__name__, "error": exc.message}
    return None


@cli.command("bulk-load")
@click.argument("file", type=str)
@click.option(
    "--format",
    "fmt",
    type=click.Choice(["auto", "json", "ndjson"], case_sensitive=False),
    default="auto",
    show_default=True,
    help="json = array of documents, ndjson = one document per line.",
)
@click.option("--concurrency", "-c", type=click.IntRange(1, 64), default=4, show_default=True)
@click.option("--report", type=click.Path(dir_okay=False), help="Write failures to this file.")
@click.option(
    "--retry-report",
    is_flag=True,
    help="FILE is a --report file: re-send its failures with their original request_ids.",
)
@click.option("--stop-on-error", is_flag=True, help="Stop at the first failure (sequential).")
@click.pass_context
def bulk_load_cmd(
    ctx: click.Context,
    file: str,
    fmt: str,
    concurrency: int,
    report: str | None,
    retry_report: bool,
    stop_on_error: bool,
) -> None:
    """Insert many documents from FILE (JSON array or NDJSON; '-' for stdin).

    Each document gets its own request_id, so retrying a --report file with
    --retry-report is idempotent even for OUTCOME_UNKNOWN failures.
    """
    if retry_report:
        data = read_json_file(file, "report file")
        failures = data.get("failures") if isinstance(data, dict) else None
        if not isinstance(failures, list):
            raise CLIUsageError(f"{file!r} is not a bulk-load report (no 'failures' list)")
        items = [(f.get("document"), f.get("request_id") or str(uuid.uuid4())) for f in failures]
    else:
        try:
            text = sys.stdin.read() if file == "-" else Path(file).read_text(encoding="utf-8")
        except OSError as exc:
            raise CLIUsageError(f"cannot read bulk file {file!r}: {exc.strerror}") from exc
        items = [(d, str(uuid.uuid4())) for d in _parse_bulk(text, fmt.lower(), file)]

    client = get_client(ctx)
    results: list[dict[str, Any] | None] = []
    skipped = 0
    if stop_on_error or concurrency == 1:
        for i, (doc, rid) in enumerate(items):
            r = _load_one(client, i, doc, rid)
            results.append(r)
            if r is not None and stop_on_error:
                skipped = len(items) - i - 1
                break
    else:
        with ThreadPoolExecutor(max_workers=concurrency) as pool:
            results = list(pool.map(lambda a: _load_one(client, a[0], *a[1]), enumerate(items)))

    failures = [r for r in results if r is not None]
    summary = {
        "total": len(items),
        "succeeded": len(results) - len(failures),
        "failed": len(failures),
        "skipped": skipped,
        "errors": [{k: v for k, v in f.items() if k != "document"} for f in failures],
    }
    if report:
        Path(report).write_text(
            json.dumps({"source": file, "failures": failures}, indent=2, default=str),
            encoding="utf-8",
        )

    def render(s: dict[str, Any]) -> None:
        if s["errors"]:
            table(
                ["index", "doc_id", "error_code", "error"],
                [[e["index"], e["doc_id"], e["error_code"], e["error"]] for e in s["errors"]],
                title="Failures",
            )

    if is_json(ctx):
        emit_json(summary)
    else:
        render(summary)
    if failures or skipped:
        warn(
            f"inserted {summary['succeeded']} of {summary['total']} document(s); "
            f"{summary['failed']} failed, {skipped} skipped"
        )
        if report:
            info(
                f"failures written to {report} (retry: docstore bulk-load {report} --retry-report)"
            )
        sys.exit(EXIT_PARTIAL)
    success(f"inserted {summary['succeeded']} document(s)")


# ── Admin + dev commands ──────────────────────────────────────────────────────

cli_admin.register(cli)
cli_dev.register(cli)
cli_menu.register(cli)


def main() -> None:
    """CLI entrypoint."""
    try:
        cli(obj={})
    except KeyboardInterrupt:
        click.echo("Interrupted.", err=True)
        sys.exit(130)


__all__ = ["cli", "get_obj", "json_obj", "main", "query_all"]


if __name__ == "__main__":
    main()
