"""Developer commands: test, bench, demo.

These wrap the project's real test suite (pytest markers, as in the Makefile), the
benchmark scripts in bench/, the scripted in-process demo (scripts/demo.py) and the
live cluster demo (docstore.client.live_demo). test/bench/in-process demo need a
source checkout of the repository.
"""

from __future__ import annotations

import contextlib
import os

# runs python/pytest from this interpreter, fixed argv (bandit B404)
import subprocess  # nosec B404
import sys
from pathlib import Path
from typing import Any

import click

from docstore.client.cli_support import (
    EXIT_INTERRUPTED,
    EXIT_OP_FAILED,
    CLIUsageError,
    confirm_or_abort,
    emit_json,
    error,
    get_client,
    info,
    is_json,
    success,
)

TEST_SUITES: dict[str, tuple[list[str], str]] = {
    "all": (["-m", "unit or integration or fault or security"], "everything (make test)"),
    "fast": (["-m", "unit or integration"], "unit + integration (make test-fast)"),
    "unit": (["-m", "unit"], "unit tests (make test-unit)"),
    "integration": (["-m", "integration"], "integration tests"),
    "fault": (["-m", "fault"], "fault injection; sets ENABLE_TEST_HOOKS=true (make test-fault)"),
    "security": (["-m", "security"], "security tests (make test-security)"),
    "cli": (
        ["tests/unit/test_client_cli.py", "tests/unit/test_cli_unified.py"],
        "CLI and SDK tests",
    ),
    "docker": (
        ["tests/integration/test_smoke_docker.py", "-p", "no:randomly"],
        "smoke test against the running Docker cluster",
    ),
}


def repo_root() -> Path:
    """The source checkout (directory with pyproject.toml + src/docstore)."""
    candidates = [Path.cwd(), *Path.cwd().parents, *Path(__file__).resolve().parents]
    for p in candidates:
        if (p / "pyproject.toml").is_file() and (p / "src" / "docstore").is_dir():
            return p
    raise CLIUsageError(
        "this command needs the Sharded-Docstore source checkout; run it from inside the repository"
    )


def _env(root: Path, extra: dict[str, str] | None = None) -> dict[str, str]:
    env = dict(os.environ)
    src = str(root / "src")
    env["PYTHONPATH"] = src + (os.pathsep + env["PYTHONPATH"] if env.get("PYTHONPATH") else "")
    env.update(extra or {})
    return env


def _client_env(ctx: click.Context) -> dict[str, str]:
    """Credentials/URLs the CLI resolved (e.g. from --env-file), for child processes."""
    c = get_client(ctx)
    env = {"ROUTER_URL": c.router_url, "COORDINATOR_URL": c.coordinator_url}
    if c.api_key:
        env["CLIENT_API_KEY"] = c.api_key
    if c.admin_token:
        env["ADMIN_TOKEN"] = c.admin_token
    return env


def _run(argv: list[str], root: Path, env: dict[str, str], verbose: bool) -> int:
    if verbose:
        info("$ " + " ".join(argv))
    try:
        proc = subprocess.run(argv, cwd=root, env=env, check=False)  # noqa: S603  # nosec B603
        return proc.returncode
    except KeyboardInterrupt:
        return EXIT_INTERRUPTED


# ── test ──────────────────────────────────────────────────────────────────────


@click.command(
    "test",
    context_settings={"ignore_unknown_options": True, "allow_extra_args": True},
    epilog="\b\nSuites:\n"
    + "\n".join(f"  {k:<12} {v[1]}" for k, v in TEST_SUITES.items())
    + "\n\nExtra arguments after -- are passed to pytest, e.g. docstore test unit -- -x -vv",
)
@click.argument("suite", type=click.Choice(sorted(TEST_SUITES)), default="fast")
@click.option("-k", "keyword", default=None, help="Only run tests matching this expression.")
@click.option("--cov", is_flag=True, help="Collect coverage for src/docstore.")
@click.option("-x", "--exitfirst", is_flag=True, help="Stop at the first failure.")
@click.argument("pytest_args", nargs=-1, type=click.UNPROCESSED)
@click.pass_context
def test_cmd(
    ctx: click.Context,
    suite: str,
    keyword: str | None,
    cov: bool,
    exitfirst: bool,
    pytest_args: tuple[str, ...],
) -> None:
    """Run the project's pytest suites (exit code = pytest's exit code).

    \b
    Examples:
      docstore test                 # unit + integration
      docstore test cli
      docstore test fault -x
      docstore --env-file .env test docker
    """
    root = repo_root()
    sel, _ = TEST_SUITES[suite]
    argv = [sys.executable, "-m", "pytest"]
    argv += sel if suite in ("cli", "docker") else ["tests/", *sel]
    if keyword:
        argv += ["-k", keyword]
    if exitfirst:
        argv.append("-x")
    if cov:
        argv += ["--cov=src/docstore", "--cov-report=term-missing"]
    argv += list(pytest_args)
    extra = {"ENABLE_TEST_HOOKS": "true"} if suite == "fault" else {}
    if suite == "docker":
        extra.update(_client_env(ctx))
        extra["DOCSTORE_LIVE_SMOKE"] = "1"  # the smoke test is opt-in
    rc = _run(argv, root, _env(root, extra), True)
    if rc == 0:
        success(f"test suite '{suite}' passed")
    else:
        error(f"test suite '{suite}' failed (pytest exit {rc})")
    sys.exit(rc)


# ── bench ─────────────────────────────────────────────────────────────────────


@click.group("bench")
def bench_grp() -> None:
    """Benchmarks (bench/runner.py, bench/plot.py, bench/load_generator.py)."""


@bench_grp.command("run")
@click.option("--no-plot", is_flag=True, help="Skip figure generation (bench/plot.py).")
@click.pass_context
def bench_run_cmd(ctx: click.Context, no_plot: bool) -> None:
    """Run the full benchmark suite on in-process clusters and write results/ (make bench).

    Measures throughput/latency, query routing, failover recovery and migration pause;
    figures go to docs/figures/.
    """
    root = repo_root()
    env = _env(root)
    rc = _run([sys.executable, "-m", "bench.runner"], root, env, True)
    if rc == 0 and not no_plot:
        rc = _run([sys.executable, "-m", "bench.plot"], root, env, True)
    if rc == 0:
        success("benchmarks finished: see results/ and docs/figures/")
    sys.exit(rc)


@bench_grp.command("load")
@click.option("--ops", type=click.IntRange(min=1), default=1000, show_default=True)
@click.option("--concurrency", type=click.IntRange(min=1), default=10, show_default=True)
@click.option("--read-ratio", type=click.FloatRange(0, 1), default=0.7, show_default=True)
@click.option("--seed", type=int, default=42, show_default=True)
@click.pass_context
def bench_load_cmd(
    ctx: click.Context, ops: int, concurrency: int, read_ratio: float, seed: int
) -> None:
    """Drive a mixed read/write load against the running cluster's router."""
    root = repo_root()
    env = _env(root, _client_env(ctx))
    argv = [
        sys.executable,
        "-m",
        "bench.load_generator",
        "--router-url",
        get_client(ctx).router_url,
        "--ops",
        str(ops),
        "--concurrency",
        str(concurrency),
        "--read-ratio",
        str(read_ratio),
        "--seed",
        str(seed),
    ]
    sys.exit(_run(argv, root, env, True))


# ── demo ──────────────────────────────────────────────────────────────────────


@click.command("demo")
@click.option(
    "--in-process",
    is_flag=True,
    help="Run the scripted in-process demo (scripts/demo.py) instead; no Docker.",
)
@click.option(
    "--docs",
    "n_docs",
    type=click.IntRange(10, 5000),
    default=60,
    show_default=True,
    help="Sample documents to load.",
)
@click.option("--shard", default=None, help="Shard whose primary is failed (default: auto).")
@click.option("--seed", type=int, default=None, help="Seed for reproducible sample data.")
@click.option("--container-prefix", default="docstore-", show_default=True)
@click.option("--cleanup", is_flag=True, help="Delete the demo documents at the end.")
@click.option("--yes", "-y", is_flag=True, help="Do not ask before pausing a primary container.")
@click.pass_context
def demo_cmd(
    ctx: click.Context,
    in_process: bool,
    n_docs: int,
    shard: str | None,
    seed: int | None,
    container_prefix: str,
    cleanup: bool,
    yes: bool,
) -> None:
    """End-to-end, self-verifying demo on the running Docker cluster.

    \b
     1 load sample documents          7 stale-primary write rejection
     2 distribution across shards     8 restore failed primary + recovery
     3 CRUD and distributed queries   9 live key-range migration
     4 primary vs follower reads     10 data integrity + checksums
     5 writes during primary failure 11 final cluster status
     6 automatic failover + term bump
    \b
    The primary failure is a real `docker pause` of one primary container (it is
    unpaused again in step 7, and always on exit). Every step verifies its result;
    exit code 0 means every verification passed.

    \b
    Examples:
      docstore --env-file .env demo --yes
      docstore demo --in-process
    """
    from docstore.client import live_demo

    if in_process:
        info("running scripts/demo.py (in-process cluster, no Docker)…")
        try:
            live_demo.run_in_process_demo()
        except KeyboardInterrupt:
            sys.exit(EXIT_INTERRUPTED)
        except Exception as exc:
            error(f"in-process demo failed: {exc}")
            sys.exit(EXIT_OP_FAILED)
        success("in-process demo completed")
        return

    confirm_or_abort(
        ctx,
        "The demo writes sample data, pauses one primary container and "
        "migrates a key range on the running cluster. Continue?",
        yes,
    )
    cfg = live_demo.DemoConfig(
        n_docs=n_docs, shard=shard, seed=seed, container_prefix=container_prefix, cleanup=cleanup
    )
    demo = live_demo.LiveDemo(ctx, get_client(ctx), cfg)
    redirect: Any = (
        contextlib.redirect_stdout(sys.stderr) if is_json(ctx) else contextlib.nullcontext()
    )
    try:
        with redirect:
            results = demo.run()
    except KeyboardInterrupt:
        demo.restore_paused()
        error("demo interrupted")
        sys.exit(EXIT_INTERRUPTED)
    ok = bool(results) and len(results) == len(live_demo.STEPS) and all(r.ok for r in results)
    if is_json(ctx):
        emit_json({"run_id": demo.s.run_id, "passed": ok, "steps": [r.__dict__ for r in results]})
    if not ok:
        error("demo FAILED — see the failing step above")
        sys.exit(EXIT_OP_FAILED)
    success(f"all {len(results)} demo steps passed (run {demo.s.run_id})")


def register(cli: click.Group) -> None:
    for cmd in (test_cmd, bench_grp, demo_cmd):
        cli.add_command(cmd)
