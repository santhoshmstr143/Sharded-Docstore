"""Interactive menu for the ``docstore`` CLI.

Run ``docstore`` with no arguments (on a terminal) or ``docstore menu``: pick an action by
number, answer the prompts, see the result, and return to the menu. Each action builds
the same argv you could type yourself and runs it through the normal commands, so the
menu and the flag-based CLI always behave identically.
"""

from __future__ import annotations

import shlex
from collections.abc import Callable

import click

from docstore.client.cli_support import get_obj

Builder = Callable[[], list[str] | None]


def _ask(label: str, default: str | None = None, required: bool = True) -> str:
    while True:
        value: str = click.prompt(
            click.style(f"  {label}", fg="cyan"),
            default=default if default is not None else ("" if not required else None),
            show_default=bool(default),
        )
        value = value.strip()
        if value or not required:
            return value
        click.secho("  a value is required", fg="yellow")


def _ask_int(label: str, default: int | None = None) -> str:
    while True:
        value = _ask(label, None if default is None else str(default))
        try:
            int(value)
            return value
        except ValueError:
            click.secho("  please enter a whole number", fg="yellow")


def _choice(label: str, options: list[str], default: str) -> str:
    return str(
        click.prompt(
            click.style(f"  {label}", fg="cyan"),
            type=click.Choice(options, case_sensitive=False),
            default=default,
        )
    )


def _confirm(label: str) -> bool:
    return click.confirm(click.style(f"  {label}", fg="yellow"), default=False)


# ── Action builders: each returns the argv to run, or None to cancel ─────────


def _insert() -> list[str] | None:
    doc = _ask('document JSON (e.g. {"doc_id": 1, "name": "alice"})')
    return ["insert", "-d", doc]


def _get() -> list[str] | None:
    return [
        "get",
        _ask_int("doc_id"),
        "--read-mode",
        _choice("read from", ["primary", "follower"], "primary"),
    ]


def _update() -> list[str] | None:
    doc_id = _ask_int("doc_id")
    doc = _ask('new document JSON (doc_id optional, e.g. {"name": "bob"})')
    return ["update", doc_id, "-d", doc]


def _delete() -> list[str] | None:
    doc_id = _ask_int("doc_id")
    return ["delete", doc_id] if _confirm(f"delete doc {doc_id}?") else None


def _query() -> list[str] | None:
    argv = ["query", "-q", _ask("filter JSON", "{}")]
    sort = _ask("sort by field (blank = none)", required=False)
    if sort:
        argv += ["-s", sort, "--sort-dir", _choice("direction", ["asc", "desc"], "asc")]
    argv += ["--limit", _ask_int("max results", 20)]
    fields = _ask("fields to show, comma separated (blank = all)", required=False)
    if fields:
        argv += ["--fields", fields]
    return [*argv, "--read-mode", _choice("read from", ["primary", "follower"], "primary")]


def _list_all() -> list[str] | None:
    return ["query", "--all"]


def _count() -> list[str] | None:
    return ["query", "-q", _ask("filter JSON", "{}"), "--count"]


def _bulk() -> list[str] | None:
    path = _ask("path to JSON array / NDJSON file")
    return ["bulk-load", path, "--report", "bulk-failures.json"]


def _migrate() -> list[str] | None:
    argv = [
        "migrate",
        "start",
        "--from-shard",
        _ask("from shard", "shard0"),
        "--to-shard",
        _ask("to shard", "shard1"),
        "--start",
        _ask_int("range start (inclusive)"),
        "--end",
        _ask_int("range end (exclusive)"),
        "--watch",
    ]
    return argv if _confirm("start this migration?") else None


def _migration_status() -> list[str] | None:
    return ["migrate", "status", _ask("migration id")]


def _failover() -> list[str] | None:
    shard = _ask("shard id", "shard0")
    if not _confirm(f"promote {shard}'s follower to primary?"):
        return None
    return ["failover", shard, "--yes"]


def _node() -> list[str] | None:
    names = _ask("node names (blank = all)", required=False)
    return ["node", "status", *names.split()]


SECTIONS: list[tuple[str, list[tuple[str, Builder]]]] = [
    (
        "Documents",
        [
            ("List all documents", _list_all),
            ("Insert a document", _insert),
            ("Get a document", _get),
            ("Update a document", _update),
            ("Delete a document", _delete),
            ("Query documents", _query),
            ("Count matching documents", _count),
            ("Bulk-load from file", _bulk),
        ],
    ),
    (
        "Cluster",
        [
            ("Cluster status", lambda: ["cluster", "status"]),
            ("Cluster health check", lambda: ["cluster", "health"]),
            ("Shard map", lambda: ["shardmap"]),
            ("Documents per shard", lambda: ["cluster", "distribution"]),
            ("Replication status", lambda: ["replication"]),
            ("Node status", _node),
            ("Doctor (diagnose problems)", lambda: ["doctor"]),
        ],
    ),
    (
        "Admin",
        [
            ("Migrate a key range", _migrate),
            ("List migrations", lambda: ["migrate", "list"]),
            ("Migration status", _migration_status),
            ("Manual failover", _failover),
        ],
    ),
]


CAPTIONS: dict[str, str] = {
    "List all documents": "show every document stored across all shards",
    "Insert a document": "add a new JSON document (needs a unique doc_id)",
    "Get a document": "fetch one document by its doc_id",
    "Update a document": "replace an existing document with new JSON",
    "Delete a document": "remove a document by its doc_id",
    "Query documents": "search across all shards with a filter, sort, limit",
    "Count matching documents": "how many documents match a filter",
    "Bulk-load from file": "insert many documents from a JSON / NDJSON file",
    "Cluster status": "shards, primaries, followers, terms and leases",
    "Cluster health check": "PASS/FAIL checks for router, coordinator, shards",
    "Shard map": "which shard owns which doc_id range",
    "Documents per shard": "how documents are spread across shards",
    "Replication status": "primary vs follower sequence numbers and lag",
    "Node status": "role, term, doc count of each shard node",
    "Doctor (diagnose problems)": "find what is broken and how to fix it",
    "Migrate a key range": "move a doc_id range live from one shard to another",
    "List migrations": "all past and running migrations",
    "Migration status": "progress of one migration by its id",
    "Manual failover": "promote a shard's follower to primary",
    "Exit": "leave the menu",
}


def _print_menu(items: list[tuple[str, Builder]]) -> None:
    width = max(len(label) for label, _ in items) + 2
    rule = "─" * (width + 60)
    click.echo()
    click.secho(f"╭─ Sharded-Docstore {rule[19:]}╮", fg="cyan", bold=True)

    def line(num: str, label: str) -> None:
        caption = click.style(CAPTIONS.get(label, ""), dim=True)
        click.echo(f"   {click.style(num, fg='cyan')}  {label.ljust(width)}{caption}")

    n = 0
    for title, entries in SECTIONS:
        click.secho(f"  {title}", bold=True)
        for label, _ in entries:
            n += 1
            line(f"{n:>2}", label)
    line(" 0", "Exit")
    click.secho(f"╰{rule}╯", fg="cyan", bold=True)


def run_menu(ctx: click.Context) -> None:
    from docstore.client.cli import cli  # late import: cli imports this module

    obj = get_obj(ctx)
    obj["output"] = "table"
    items = [entry for _, entries in SECTIONS for entry in entries]
    try:
        while True:
            _print_menu(items)
            choice = click.prompt(
                click.style("Select", bold=True), type=click.IntRange(0, len(items))
            )
            if choice == 0:
                break
            label, build = items[choice - 1]
            click.secho(f"\n▶ {label}", bold=True)
            argv = build()
            if argv is None:
                click.secho("  cancelled", dim=True)
                continue
            click.secho(f"  $ docstore {shlex.join(argv)}", dim=True)
            click.echo()
            try:
                cli.main(argv, prog_name="docstore", obj=obj, standalone_mode=False)
            except click.ClickException as exc:
                exc.show()
            except SystemExit:
                pass  # commands exit with semantic codes; the menu keeps going
            click.prompt(
                click.style("\nPress Enter to continue", dim=True),
                default="",
                show_default=False,
            )
    except (click.Abort, EOFError, KeyboardInterrupt):
        click.echo()
    click.secho("Bye!", fg="cyan")


@click.command("menu")
@click.pass_context
def menu_cmd(ctx: click.Context) -> None:
    """Interactive menu: pick an action by number and answer the prompts."""
    run_menu(ctx)


def register(cli: click.Group) -> None:
    cli.add_command(menu_cmd)
