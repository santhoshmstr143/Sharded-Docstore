# `docstore` CLI reference

The `docstore` command talks to a running cluster: the **router** for documents and queries,
the **coordinator** for cluster administration, and (for a few diagnostics) the **shard nodes**
directly. It also wraps the project's test suites, benchmarks and demos.

- Quick overview and setup: [README → Command-line interface](../README.md#command-line-interface)
- Every command also documents itself: `docstore --help`, `docstore <command> --help`

---

## 1. Install and connect

```bash
make setup          # once: .venv with all dependencies
make install        # installs the `docstore` command into .venv (pip install -e .)
source .venv/bin/activate
```

Without installing: `PYTHONPATH=src python -m docstore.client ...` works the same.

The CLI needs the cluster's secrets. Pick one:

```bash
docstore --env-file .env cluster health          # read them from the file `make up` wrote
set -a; source .env; set +a                      # or export them for this shell
docstore cluster health
```

| Credential | Used for | Option / variable |
|---|---|---|
| Client API key | documents, queries, `node status`, `shardmap --source router` | `--api-key` / `CLIENT_API_KEY` |
| Admin token | `status`, `shardmap`, `cluster`, `replication`, `failover`, `migrate`, `doctor` | `--admin-token` / `ADMIN_TOKEN` |

Precedence: command-line option → environment variable → `--env-file`.

### Global options (put them **before** the command)

| Option | Default | Purpose |
|---|---|---|
| `--router-url` | `http://127.0.0.1:8000` (`ROUTER_URL`, `DOCSTORE_ROUTER_URL`) | Router |
| `--coordinator-url` | `http://127.0.0.1:8100` (`COORDINATOR_URL`, `DOCSTORE_COORDINATOR_URL`) | Coordinator |
| `--api-key`, `--admin-token` | from the environment | Credentials |
| `--env-file PATH` | — | Read credentials/URLs from a `KEY=VALUE` file |
| `-o, --output auto\|table\|json` | `auto` | `auto` = tables on a terminal, JSON when piped |
| `-v, --verbose` | off | Log every HTTP request/response to stderr |
| `--timeout SECONDS` | `10` | HTTP timeout |
| `--node-host HOST` | `DOCSTORE_NODE_HOST` | Host used to reach shard nodes directly (`node status`, `replication`, `doctor`). Default: the shard-map name, or `127.0.0.1` if it does not resolve (Docker publishes 8200–8205 on loopback) |

Output contract: in `json` mode stdout carries only JSON (the raw API response where one exists);
progress, hints and errors always go to stderr, so `docstore -o json … | jq` is safe.

---

## 2. Interactive menu

```bash
docstore            # on a terminal, no arguments → menu (piped: prints help)
docstore menu       # explicit
make menu           # same, with --env-file .env
```

Pick an action by number, answer the prompts, see the result, press Enter to return. Each
action prints the equivalent command (`$ docstore …`) before running it, so the menu doubles as
a way to learn the flags. Delete, migrate and failover ask for confirmation. `0` or Ctrl-C exits.

| # | Action | Runs |
|---|---|---|
| 1 | List all documents | `query --all` |
| 2–5 | Insert / Get / Update / Delete | `insert -d`, `get`, `update`, `delete` |
| 6 | Query documents | `query -q … -s … --limit … --fields …` |
| 7 | Count matching documents | `query --count` |
| 8 | Bulk-load from file | `bulk-load FILE --report bulk-failures.json` |
| 9–15 | Cluster status, health, shard map, documents per shard, replication, node status, doctor | `cluster …`, `shardmap`, `replication`, `node status`, `doctor` |
| 16–19 | Migrate a range, list migrations, migration status, manual failover | `migrate start --watch`, `migrate list`, `migrate status`, `failover --yes` |

---

## 3. Documents

`doc_id` is an integer in `[0, 2^63 − 1]`; the router sends each document to the shard owning
that key.

### `insert`
```bash
docstore insert -d '{"doc_id": 42, "name": "Ada", "tags": ["db"]}'
docstore insert -f doc.json            # from a file
cat doc.json | docstore insert -f -    # from stdin
```
| Option | Meaning |
|---|---|
| `-d, --doc JSON` / `-f, --file PATH\|-` | The document (exactly one of them); must contain an integer `doc_id` |
| `--request-id ID` | Idempotency key (see §7) |
| `--term N` | Pin the shard term: the primary rejects the write with `STALE_TERM` if its term differs (fencing demo) |

### `get DOC_ID`
```bash
docstore get 42                         # primary read: sees every acknowledged write
docstore get 42 --read-mode follower    # may lag; shows replication_lag
```
Prints the document; in table mode a second line shows `served_by`, `term`,
`ownership_epoch`, `applied_seq` and (follower) `replication_lag`.

### `update DOC_ID`
Full replace. `doc_id` in the body is optional (added for you) but must match if given.
```bash
docstore update 42 -d '{"name": "Ada L.", "tags": ["db", "nosql"]}'
```
Options: `-d/-f`, `--request-id`, `--term` (as for `insert`).

### `delete DOC_ID`
```bash
docstore delete 42
```
Options: `--request-id`, `--term`.

### `bulk-load FILE`
Insert many documents. `FILE` is a JSON array or NDJSON (one document per line); `-` = stdin.
```bash
docstore bulk-load data.json -c 16 --report failed.json
docstore bulk-load failed.json --retry-report     # re-send failures with their ORIGINAL request ids
docstore bulk-load data.ndjson --stop-on-error
```
| Option | Default | Meaning |
|---|---|---|
| `--format auto\|json\|ndjson` | `auto` | `auto`: `[` → JSON array, otherwise NDJSON |
| `-c, --concurrency N` | 4 | Parallel inserts (1–64) |
| `--report PATH` | — | Write every failure (index, doc_id, error_code, request_id, document) |
| `--retry-report` | off | `FILE` is a report: retry its failures idempotently (safe for `OUTCOME_UNKNOWN`) |
| `--stop-on-error` | off | Sequential; stop at the first failure (the rest are counted as skipped) |

Summary: `total`, `succeeded`, `failed`, `skipped`, `errors[]`. Exit code `8` if anything failed.

---

## 4. Queries

```bash
docstore query -q '{"rating": {"$gte": 4}}' -s rating --sort-dir desc --limit 10
docstore query -q '{"$or": [{"city": "Pune"}, {"age": {"$lt": 25}}]}' --fields name,city,age
docstore query -q '{"city": {"$in": ["Pune", "Delhi"]}}' --page 2 --page-size 20
docstore query -q '{"active": true}' --count
docstore query --all                                # every document (doc_id cursor, no skip limit)
docstore -o json query --all > backup.json
```

| Option | Default | Meaning |
|---|---|---|
| `-q, --filter JSON` | `{}` | Filter (must be a JSON object) |
| `-s, --sort-field F`, `--sort-dir asc\|desc` | none, `asc` | Sort (stable across shards) |
| `--skip N`, `--limit N` | 0, 100 | `skip ≤ 10000`, `1 ≤ limit ≤ 1000` |
| `--page N`, `--page-size N` | —, 20 | 1-based pages, sorted by `doc_id` unless `-s` is given; not combinable with `--skip/--limit` |
| `--all` | off | Fetch every match in pages of 1000 using a `doc_id` cursor; not combinable with `--skip/--limit/--page/--count` |
| `--count` | off | Print only the number of matches |
| `--fields a,b,c` | all | Columns to show (`doc_id` always); applied by the CLI |
| `--read-mode primary\|follower` | `primary` | Replica to read from |

**Operators:** `$eq`, `$gt`, `$gte`, `$lt`, `$lte`, `$in`, `$and`, `$or`. A bare value means
`$eq`. Anything else (e.g. `$ne`, `$where`) is rejected locally with `INVALID_QUERY` (exit 5)
before a request is sent. A filter on `doc_id` goes to one shard; others fan out to all shards
and the router merges the results; `total` counts all matches, not just the page.

Table output: one column per field; when documents have too many different fields to fit the
terminal, one line per document (`DOC_ID | DOCUMENT`, truncated with `…`).

---

## 5. Cluster administration

| Command | Shows / does |
|---|---|
| `cluster status` (alias `status`) | Per shard: primary, follower, term, replica state, lease holder, ranges + epochs; registered nodes (role, term, alive, last seen); recent failovers with `failover_s`, `read_restore_s`, `write_restore_s` |
| `cluster health` | PASS/WARN/FAIL checks: router, coordinator, router-vs-coordinator map version, per-shard lease holder and replication. Exit `10` if unhealthy |
| `cluster shardmap [--source coordinator\|router]` (alias `shardmap`) | Key range → shard, primary, follower, ownership epoch. `router` = the router's cached copy (compare to spot a stale router) |
| `cluster distribution [-q FILTER] [--read-mode …]` | Documents per range and per shard, with share bars |
| `replication [SHARD] [--check]` | Primary vs follower sequence numbers and lag (asks the nodes). `--check`: exit `10` unless every follower is `SYNCED` with lag 0 |
| `node status [NODE…]` | Role, term, applied seq, doc count, lease, lag of each shard node (all nodes if none named) |
| `doctor [--container-prefix docstore-]` | End-to-end diagnosis: Docker containers, ports, auth, leases, replication, migrations — each failure with a fix hint. Exit `10` on problems |
| `failover SHARD [--yes] [--force] [--wait S]` | Promote the shard's follower; prints a before/after table. Asks for confirmation (non-interactive use needs `--yes`). `--force` promotes even an unsynced follower (**may lose committed writes**) |

`replication`, `node status` and `doctor` talk to the shard nodes directly. The Docker cluster
publishes the shard ports on `127.0.0.1:8200–8205` for this; elsewhere use `--node-host`.

### Live range migration

```bash
docstore migrate start --from-shard shard0 --to-shard shard1 --start 1000 --end 2000 --watch
docstore migrate list [--state DONE]
docstore migrate status MIGRATION_ID
docstore migrate watch MIGRATION_ID [--interval 0.5] [--timeout 600]
# legacy one-shot form (synchronous by default):
docstore migrate --from-shard shard0 --to-shard shard1 --start 1000 --end 2000 [--no-sync]
```
`--start` is inclusive, `--end` exclusive; the source must own the whole range
(`MIGRATION_CONFLICT`, exit 3, otherwise). `--watch` shows a progress bar through
`SNAPSHOT_COPY → CATCHUP → PAUSE → FINAL_CATCHUP → VERIFY → CUTOVER → CLEANUP → DONE` and exits
`0` on `DONE`, `9` on `ABORTED`, `124` on timeout.

---

## 6. Tests, benchmarks and demos

| Command | What it runs |
|---|---|
| `docstore test [SUITE] [-k EXPR] [-x] [--cov] [-- pytest args]` | `fast` (default), `all`, `unit`, `integration`, `fault` (sets `ENABLE_TEST_HOOKS=true`), `security`, `cli`, `docker`. Exit code = pytest's |
| `docstore test docker` | Opt-in smoke test against the running cluster (inserts, reads, queries and deletes one temporary document) |
| `docstore bench run [--no-plot]` | Full benchmark suite on in-process clusters → `results/`, `docs/figures/` |
| `docstore bench load [--ops N] [--concurrency N] [--read-ratio R] [--seed S]` | Mixed read/write load against the running router |
| `docstore demo --in-process` | Scripted demo inside one Python process (no Docker) |
| `docstore demo --yes [--docs N] [--shard S] [--seed S] [--cleanup]` | Self-verifying demo on the Docker cluster: loads data, checks distribution, CRUD and reads, **pauses a primary**, verifies failover, fencing, rejoin, migration and data integrity |

---

## 7. Errors, exit codes and safe retries

| Exit | Meaning | Typical `error_code` |
|---|---|---|
| 0 | Success | |
| 1 | Other error | `INTERNAL` |
| 2 | Not found | `NOT_FOUND` |
| 3 | Conflict | `DUPLICATE_KEY`, `STALE_TERM`, `NOT_PRIMARY`, `MIGRATION_CONFLICT`, `REQUEST_ID_REUSED` |
| 4 | Authentication failed | `AUTH_FAILED` |
| 5 | Invalid request | `INVALID_QUERY`, `OUT_OF_RANGE`, `VALIDATION_ERROR`, `DOC_TOO_LARGE` |
| 6 | Unavailable | network error, `REPLICATION_UNAVAILABLE`, `SHARD_UNAVAILABLE`, `SERVER_BUSY` |
| 7 | Outcome unknown | `OUTCOME_UNKNOWN` — retry with the printed `--request-id` |
| 8 | Partial failure | `bulk-load` with failures |
| 9 | Operation failed | migration aborted, failover refused, demo step failed |
| 10 | Unhealthy | `cluster health`, `doctor`, `replication --check` |
| 64 | Usage error | bad flag or JSON, `doc_id` out of range — nothing was sent |
| 124 / 130 | Timed out / interrupted | |

Errors print a one-line reason and, where useful, a hint (e.g. for `REPLICATION_UNAVAILABLE`:
the follower is not synced, so writes are refused but reads work).

**Idempotent retries.** Every write carries a `request_id` (generated if you do not pass one).
On a failed write the CLI prints it:

```
request_id: 3f2c… (retry with --request-id 3f2c…)
```

Re-running with the same id and the same document never applies the write twice — it returns
the original result. Reusing an id for a *different* write is refused with `REQUEST_ID_REUSED`.

---

## 8. Walkthroughs

### 8.1 Five-minute tour (safe)
```bash
D="docstore --env-file .env -o table"
$D cluster health
$D shardmap
$D insert -d '{"doc_id": 91000000001, "name": "tour", "n": 1}'
$D get 91000000001 --read-mode follower
$D query -q '{"name": "tour"}' --fields name,n
$D cluster distribution
$D delete 91000000001
```

### 8.2 Failover (disruptive — stops a container)
```bash
$D cluster status                              # note shard0's primary container and term
docker stop docstore-shard0-primary            # use the container that is currently primary
sleep 10
$D cluster status                              # follower promoted, term +1, replica DOWN
$D get <a shard0 doc_id>                       # reads work
$D insert -d '{"doc_id": 91000000002}'         # refused: REPLICATION_UNAVAILABLE (exit 6) — by design
docker start docstore-shard0-primary; sleep 20
$D cluster health                              # all PASS again
$D insert -d '{"doc_id": 91000000002}'         # now COMMITTED
$D cluster status                              # "Recent failovers" shows read/write restoration times
```
Writes are refused while a shard has only one live node, so an acknowledged write is never
stored on a single machine.

### 8.3 Fencing with a pinned term (safe)
```bash
$D insert -d '{"doc_id": 91000000003}' --term 1   # STALE_TERM (exit 3): nothing written
$D get 91000000003                                 # NOT_FOUND proves it
```

### 8.4 Live migration there and back (safe)
```bash
$D migrate start --from-shard shard0 --to-shard shard1 --start 91000005000 --end 91000005100 --watch
$D shardmap
$D migrate start --from-shard shard1 --to-shard shard0 --start 91000005000 --end 91000005100 --watch
```
