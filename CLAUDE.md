# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## What this is

A portable dbt package that models event-sourced ledger data produced by
[`es-entity`](https://github.com/GaloyMoney/es-entity) /
[`cala-ledger`](https://github.com/GaloyMoney/cala), plus a DuckDB harness so the
whole package builds and tests locally from committed seeds with no cloud
credentials, plus an MCP server (`mcp/`) that exposes ledger semantics over
the built marts to an agent, plus an extractor (`extract/`) that lands the
same tables from a live cala Postgres with the outbox as the change log.

The deliverable is the **tests**, not the models: a reconciliation suite that
independently recomputes balances from raw entries and compares them to the
balances cala itself persisted.

## Build and Development Commands

### Setup
- `make install` — `uv sync`; installs dbt-core + dbt-duckdb into `.venv/`
- Python is pinned in `.python-version`; `uv` manages everything

### dbt (run from repo root, all target DuckDB by default)
- `make seed` — load `fixtures/seed/*.csv` into DuckDB (`dbt seed`)
- `make run` — build models only
- `make test` — run tests only
- `make build` — `dbt seed`, then `dbt build --exclude resource_type:seed`. This is what CI runs.
  The two steps are deliberate: staging reads seeds through `source()`, which
  dbt does not order after seeds, so one `dbt build` races on a fresh database.
- `make build FULL_REFRESH=1` — rebuild incremental models. Required after `make fixtures`
  (the seeds are replaced, and `stg_cala_entries` would otherwise keep the old batch).
- `make docs` — generate the dbt docs site
- `make quality` — `dbt run --select tag:quality --no-write-json`: refresh the KPI marts from what the
  hooks recorded (a run's own results reach the marts on the next materialisation; no tests re-run).
  It leaves `target/manifest.json` alone, so the MCP server keeps the last full invocation's manifest.
- `--vars '{cala_warehouse_record_quality: false}'` on any dbt command — the quality hooks record nothing
  (unset, they record only when this project is the root; a consuming project opts in with `true`)
- `TARGET=bigquery make build` — same package against BigQuery (needs credentials, see `dbt/profiles.yml`)
- Single model: `cd dbt && uv run dbt build --select fct_entries+`
- Single test: `cd dbt && uv run dbt test --select assert_balances_reconcile`
- Bounded load: `--vars '{"entries_as_of": "2026-01-01T00:00:00"}'` stops `stg_cala_entries` at a watermark
- Benchmark: `uv run python scripts/benchmark_incremental.py` (needs a seeded database)

### MCP server (mcp/)
- `make mcp` — start the read-only MCP server on stdio (`uv run cala-mcp`). Needs `make build` first.
- `make mcp-test` — `uv run pytest`; the suite reads `dbt/target/manifest.json` and
  `dbt/cala_warehouse.duckdb` and skips if they are missing.
- Single test: `uv run pytest mcp/tests/test_reconcile.py -k green`
- Call a tool without MCP: `uv run python -c "from cala_mcp.tools import reconcile; print(reconcile()['mismatches'])"`
- `CALA_WAREHOUSE_MANIFEST`, `CALA_WAREHOUSE_DUCKDB` — override the artefact paths

### Extractor (extract/)
- `make fixture-pg` — Docker Postgres on 5434 loaded with `fixtures/schema.sql` + the seeds; `make fixture-pg-stop` removes it
- `make extract` — `uv run cala-extract --verify` from `$CALA_PG_URL` (defaults to the fixture Postgres)
  into `dbt/cala_warehouse.duckdb`, schema `raw`. `make clean` first if `make build` (seeds) ran on that file.
- `make build-extracted` — `dbt build --exclude resource_type:seed` on what was landed
- `make extract-test` — `uv run pytest extract/tests`; skips without `CALA_PG_URL`. DESTRUCTIVE on that
  database: every test drops and recreates its `public` schema.
- Single test: `uv run pytest extract/tests -k in_flight`
- Balance history by version: `uv run pytest extract/tests/test_versioned.py`; a `DIVERGED` line /
  `diverged` in `--json` means the source was restored or rewritten under the warehouse (exit 1 with `--verify`)
- `uv run cala-extract --json`, `--full-refresh`, `--destination bigquery`, `--page-size N`
- `uv run python -m cala_extract.fixture_db $URL` — load schema + seeds into any Postgres
- `uv run cala-extract --forget-event-types forgot,erased` — event types that file an erasure (default `forgot`)

### Erasure (extract/cala_extract/erasure.py)
- `make erase ARGS="account <uuid> --reason DSAR-42 --requested-by ops --with-entries"` — `cala-erase`, then
  `dbt build --exclude resource_type:seed` so the marts are re-materialised and the control runs
- `make erasures` — print `raw.cala_erasure_log`; `uv run cala-erase reapply` re-redacts every logged erasure on every row
- `uv run cala-erase account-set|transaction|entry|journal <uuid> --reason ...`
- Tests: `uv run pytest extract/tests/test_erase.py`; the first half runs on a DuckDB file filled from the seeds
  (no Postgres), the Postgres half (`-k "reapplied or forget"`) needs `CALA_PG_URL`

### Fixtures
- `make fixtures` — regenerate `fixtures/seed/` by running cala's own integration
  test suite in Docker and dumping the resulting tables. Needs Docker and a
  checkout of cala at `../cala` (override with `CALA_DIR=...`).
- Never hand-edit seed CSVs. They must come from cala's code so the schemas
  and event sequences are real. `fixtures/MANIFEST.md` records which cala
  produced them and what its test suite reported. `fixtures/schema.sh`
  (called by `generate.sh`) dumps `fixtures/schema.sql` from cala's migrations;
  never hand-edit that either.
- Seeds are disabled off the `duckdb` target so fixtures never land on a real warehouse.

## Architecture Overview

```
cala Postgres ──cala-extract──┐   (production path; extract/cala_extract/)
fixtures/seed/*.csv (dbt seeds)┤   (local / CI path)
        │
   raw.cala_*              the same 17 tables either way
        │
dbt/models/staging/        one model per entity event stream; unpacks event JSON
        │                  into typed columns, keeps `context` for audit lineage
dbt/models/marts/          dims, facts, and the trial balance report;
        │                  dim_account_set_members (closure now) and
        │                  dim_account_set_members_history (closure over outbox sequence);
        │                  dim_tx_templates / dim_tx_template_entries: every template
        │                  version and its entries as CEL source, constants parsed
        │                  (dbt/macros/cel.sql); fct_transactions.tx_template_version
        │
dbt/tests/                 singular tests = the accounting controls
        │
dbt/macros/quality.sql     on-run-start / on-run-end hooks: every invocation appends
quality.*                  its test results, model row counts and source freshness
stg_quality_* / marts      -> fct_test_results, fct_row_count_drift, rpt_quality_kpis
        │                     (tag:quality; `make quality` refreshes them)
mcp/cala_mcp/              MCP server over dbt/target/manifest.json + the DuckDB file
  manifest.py              Manifest / Relation: models, columns, grain, lineage; require() gate
  db.py                    read-only DuckDB connection; Decimal -> exact string
  tools.py                 describe_model, list_models, trial_balance,
                           explain_account_balance, explain_transaction, reconcile,
                           erasures, quality_kpis as plain functions; _set_rollup: the
                           set control's warehouse side, current closure or (as_of)
                           membership at each posting
  server.py                MCPServer registration, ToolError mapping, stdio entrypoint
mcp/tests/                 pytest over the built warehouse (no fixtures of its own)

extract/cala_extract/      dlt source over cala's Postgres
  tables.py                what is a stream (outbox-keyed, merge) vs versioned (by version
                           against a driver, merge) vs state (replace);
                           column discovery + casts from information_schema
  source.py                Snapshot (REPEATABLE READ + xid marker), outbox resource with
                           the contiguity watermark, keyed transformers, resolve_watermark,
                           versioned_rows (driver comparison, seam check, divergence)
  pipeline.py              build_pipeline (duckdb | bigquery), extract(), RunSummary, seed guard,
                           landed_versions (the per-key watermark, read from the warehouse)
  cli.py                   `cala-extract`
  fixture_db.py            load schema.sql + seeds into a Postgres (tests, CI, make fixture-pg)
extract/tests/             pytest against that Postgres; needs CALA_PG_URL
```

### The controls (dbt/tests/)
| test | invariant |
|---|---|
| `assert_debits_equal_credits` | per (transaction, currency), Σ debit units = Σ credit units |
| `assert_debits_equal_credits_per_layer` | same per (transaction, currency, layer); undocumented in cala, enforced by its `prep_entries` |
| `assert_no_sequence_gaps` | per entity id, sequence = 1..n on every staged stream (completeness) |
| `assert_balance_history_complete` | per (journal, account, currency), landed `cala_balance_history` versions = 1..`cala_current_balances.latest_version`: no gap, no duplicate, no key on one side only (completeness of the by-version load) |
| `assert_balances_reconcile` | `fct_account_balances` = `stg_cala_balances` on the full grain, exact decimals |
| `assert_account_set_balances_reconcile` | cala's set balances = rollup through `dim_account_set_members`, scoped to the set's journal |
| `assert_erased_entities_hold_no_personal_data` | for every entity in `stg_cala_erasures`, no personal field holds a value in staging, the marts that carry it, the raw state tables or the outbox payloads |
| `assert_entries_match_their_template` | per transaction, lines and the entries of the template version it was posted with pair one-to-one on `entry_sequence = entry_position`, and every constant the template states equals the posted value |
| `assert_membership_history_matches_current_closure` | the open intervals of `dim_account_set_members_history` = `dim_account_set_members` on (set, member, path), same kind and depth, one open interval per path |

### Things that are easy to get wrong here
- Account-set membership is NOT in `cala_account_set_events`; it only exists on
  the outbox. `stg_cala_account_set_members` reads `cala_persistent_outbox_events`.
- A set belongs to one journal, an account does not. cala rolls a posting only
  into ancestor sets in the posting's journal. Any set-level aggregate must
  join the set's `journal_id`.
- cala writes all three layers on first touch of an (account, currency), so a
  0/0 layer on cala's side with no entries on ours is a match, not a gap.
- `layer` and `direction` arrive PascalCase in event JSON (`Settled`) but
  lowercase in Postgres enums; staging lowercases them.
- `context` is null in the fixtures (cala's tests set none). Keep the column anyway.
- A membership change never moves a set balance: cala refuses to add or remove
  a member with balance history in the set's journal (`MemberHasBalanceHistory`,
  since cala 0.15.0; older cala posted `ACCOUNT_SET_ADD_MEMBER_*` /
  `_REMOVE_MEMBER_*` entries to the set's account instead). A posting rolls into
  the sets its account is in when it is posted. So an as-of set rollup attributes
  each entry by the membership at its `fct_entries.outbox_sequence`, not at the
  cutoff and not at the entry's `recorded_at` (backdatable).
- Order membership and postings by outbox sequence, never by `recorded_at`.
  `dim_account_set_members_history` intervals are `[valid_from_sequence,
  valid_to_sequence)`; its `valid_from` / `valid_to` are the operation clock of
  the two changes and can be inverted (valid at no instant on that axis).
- `cala_balance_history` is never announced on the outbox and its `recorded_at`
  is `NOW()`: neither can drive it. `cala_current_balances.latest_version` can.
- `cala_balance_history` versions are in lock order but dated at transaction
  start (`NOW()`): concurrent postings to one balance make a version dated
  before a lower one. An as-of cutoff inside that window mismatches on
  recorded_at; that is the axis, not a bug (README "Finding: as-of
  reconciliation and backdated entries").
- A tx template's version is its event `sequence` (what cala's posting path
  checks), not `values.version` (hardcoded 1). A transaction records only
  `tx_template_id`; `fct_transactions.tx_template_version` attributes the
  version (the only one, else the one valid at `created_at`).
- A posted line comes from the template entry at its position: cala gives the
  n-th template entry `sequence` n. Match on `entry_sequence = entry_position`,
  never on `entry_type` (unique per template only by convention). Template
  fields are CEL source; `cel_literal()` recognises constants and returns null
  for anything computed. Never evaluate CEL in the warehouse.

### Extractor rules (extract/)
- The cursor is the outbox `sequence`, never `recorded_at` (caller-supplied
  and backdatable; see README "Extraction"). The watermark advances only
  across contiguous sequences; a hole is skipped only after the xmin-horizon
  proof in `resolve_watermark`, which mirrors obix's `abandonment_proof_passed`.
  The marker is a real xid from an auto-commit statement taken after the
  snapshot; the snapshot's own xmax is not a valid marker.
- Everything is read from one REPEATABLE READ snapshot so streams and state
  agree. Do not add a resource that opens its own connection for data.
- Streams (`*_events` + outbox) are `merge` on their unique key; state tables
  are `replace`. A new `*_events` table becomes a `Stream` in `tables.py` only
  with the outbox payload types that announce it; if the outbox does not
  announce every write to it (templates), it is state.
- Versioned tables (`cala_balance_history`) are `merge` on (key, version),
  loaded by version: the per-key watermark is the highest version landed,
  read from the destination by `landed_versions` (portable SQL through dlt's
  sql client, never dlt state), and the snapshot compares it with the
  driver's latest version (`cala_current_balances`) passed as unnest arrays
  (no temp tables: the snapshot is READ ONLY). A table qualifies as a
  `Versioned` only if upstream it is insert-only, each version commits with
  the driver row that records it, a key's versions commit in order, and a
  row id on the history matches one on the driver for the seam check.
  Never load over a diverged key (ahead, missing, rewritten seam): report
  it in `RunSummary.diverged` and fail `--verify`; only `--full-refresh`
  realigns.
- Column lists come from information_schema with one cast per type family so
  the landed shape equals the seeds: UUID / JSON / enum as text, timestamptz
  as naive UTC `timestamp`. Every column gets a dlt type hint so all-NULL
  columns (`context`) still exist downstream.
- The extractor never writes to the source: the snapshot is READ ONLY and
  the proof connection only reads.
- Tests assert on `RunSummary` (watermarks, `rows_loaded`, `stalled_at`,
  `abandoned`, `diverged`, `verification_failures`) and on row-for-row
  equality with the seeds via `warehouse_checks.assert_raw_equals_seeds`.
  `load_fixtures(withhold_outbox_after=N)` + `Loaded.release()` replay "cala
  kept running", balances included (history versions of late entries held
  back, current balances rolled back to match, upserted on release).

### Erasure rules (extract/cala_extract/erasure.py)
- An erasure is targeted deletion of the personal fields in `KINDS` (name,
  description, external_id, metadata, as far as the entity has them) in every
  landed copy: the `*_events` JSON, the state row, the outbox payload. It never
  touches an amount, id, sequence, timestamp or `fields` array, so the
  reconciliation controls are unaffected; `assert_erased_entities_hold_no_personal_data`
  mirrors `KINDS` field for field. Change one, change the other.
- The log (`cala_erasure_log`) is append-only and is its own dlt source
  (`cala_warehouse`), so `--full-refresh` (which drops the `cala` source's
  resources) never drops it. It records tables, fields and row counts, never
  values and never hashes of values.
- Every `extract()` re-applies the log to the rows the run landed
  (`_dlt_load_id in loads_ids`) and logs a `reapply` row only when something
  was actually redacted again. Do not add a load path that bypasses
  `reapply`, and keep the personal fields out of any new table's replace path
  unless `KINDS` covers it.
- Forget detection reads `event_type in FORGET_EVENT_TYPES` on the rows a run
  landed and files one erasure per entity, once (`source = 'forget_event'`).
  cala emits no such event; the tests insert one the way an es-entity service
  would (`Forgot {}` staged before `forget()`, announced on the outbox).
- `Store` runs on dlt's sql client with `%s` placeholders (dlt rewrites them
  per destination); no destination-specific SQL, no JSON functions in SQL:
  the JSON is rewritten in Python row by row, so the same code runs on
  DuckDB and BigQuery.
- `stg_cala_entries` re-selects erased entry ids on every incremental run;
  the other staging models are views and need nothing. A mart that carries a
  personal field must be listed in the control's `holders`.
- Tx templates are not in `KINDS`: a template is a posting rule shared by every
  transaction posted with it, CEL source, not an entity's values. A tool that
  shows a template next to a transaction takes posted values only from the
  transaction and its entries, so an erased field stays null.

### Quality layer rules (dbt/macros/quality.sql, stg_quality_*, tag:quality)
- The hooks run in every project that installs this package (dbt runs package
  hooks too), so both are gated by `quality_recording_enabled()`: var
  `cala_warehouse_record_quality` when set, else `project_name ==
  'cala_warehouse'`. Off means nothing is created, not even the schema;
  `stg_quality_*` therefore read `optional_source(..., quality_columns(...))`,
  and `quality_columns` is also what the DDL is built from. Change one table's
  shape there and nowhere else.
- The hooks record, they never gate. `quality_record_results` must not raise
  on a failed test or an odd result; the build's exit code already carries
  that. Keep inserts to one batched statement per table so BigQuery pays one
  small job each. Both hooks end with `adapter.commit()`: a hook whose
  rendered SQL is empty never commits the transaction `statement()` opened.
- Recorded rows are facts about a past run. An invocation's own results
  reach the marts on the next materialisation (`make quality`), never in the
  same run; do not try to close that loop.
- Quality-tagged models are not row-counted (they grow by construction and
  would flag their own drift). Tag any new quality model `quality`.
- Nothing a hook records may carry a data value: no failure rows
  (`store_failures`), no error text (an errored test's message quotes the
  value that broke it), no sampled values. The quality tables are
  append-only, outside every erasure and not among the erasure control's
  `holders`; `message` is kept only for `fail` / `warn`, where it is dbt's
  own "Got N results" template.
- `is_outlier` and `all_controls_passed` are KPIs, not tests. A dbt test on
  the quality marts checks shape (grain, ranges), never "the last build was
  green"; that would make one red build fail the next one too.
- Context attributes the hooks rely on (dbt-core 1.12): `results[].node`,
  `.status`, `.failures`, `.execution_time`, `.message`; on generic test
  nodes `attached_node` and `test_metadata.name`; on every node
  `depends_on.nodes`, `tags`, `config.materialized`, `relation_name`;
  `invocation_id` and `run_started_at` from the context.

### MCP server rules (mcp/)
- Every identifier in a query comes from the manifest: `manifest.model(name)`
  for the relation, `rel.col(name)` / `rel.require(...)` for columns,
  `rel.grain` for the grain, `rel.accepted_values(col)` for enums. No
  hardcoded column lists; if a tool needs a column, describe it in the model's
  yml so the manifest carries it (`test_every_mart_documents_every_physical_column`
  enforces this for marts).
- No SQL tool, no write path. `open_warehouse()` is `read_only=True`; keep it so.
- Amounts are `Decimal` in DuckDB and exact strings in responses (`db.decimal_str`).
  Never `float()` a balance.
- Tool functions live in `tools.py` and take `manifest_path` / `duckdb_path`
  keyword arguments so tests can point them anywhere; `server.py` only wires
  them up. Raise `ManifestError` / `ValueError` for caller-fixable problems;
  `server.anticipated` turns those into `ToolError` so the agent sees the text.
- `mcp/` has no `__init__.py` on purpose: the importable package is
  `cala_mcp`, so the PyPI `mcp` package is never shadowed.
- The MCP SDK is 2.x: `MCPServer`, snake_case result fields (`is_error`,
  `structured_content`, `input_schema`).

### Source data contract (from es-entity)
Every entity has two tables:
- `cala_<entity>s` — mutable current state, updated in place
- `cala_<entity>_events` — append-only stream with `UNIQUE(id, sequence)`

Model **incrementally** on `*_events` (safe: append-only, replayable on `(id, sequence)`).
Model **full-refresh** on the current-state tables (they mutate; sequence watermarks are wrong there).

### The balance grain
Balances live at `(journal_id, account_id, currency, layer)`. Layer is one of
`settled | pending | encumbrance`. Never aggregate across layers unless a model
explicitly says it is producing an "available" balance.

`units` is a decimal. It must stay `DECIMAL(38, 18)` (DuckDB) / `BIGNUMERIC`
(BigQuery) end to end. Any cast to DOUBLE/FLOAT is a bug.

## Environment Variables

- `DBT_TARGET` — not used; pass `--target` or `make TARGET=...`
- `DBT_PROFILES_DIR` — defaults to `dbt/` (a `profiles.yml` is committed there)
- `CALA_DIR` — path to a cala checkout for `make fixtures` (default `../cala`)
- `CALA_PG_URL` — the Postgres `cala-extract` and `extract/tests` read (Makefile default: the fixture Postgres on 5434)
- `CALA_EXTRACT_PIPELINES_DIR` — dlt's local state (default `.dlt/pipelines`, gitignored)
- `FIXTURE_PG_PORT` — port for `make fixture-pg` (default 5434)
- `DBT_BIGQUERY_PROJECT`, `DBT_BIGQUERY_DATASET` — only for the `bigquery` target

## Code Style Guide

### SQL
- Lowercase keywords. One column per line. Trailing commas never; leading commas never — one column per line makes both unnecessary.
- Every model starts with a comment stating its **grain** in one line.
- Structure models as `with ... as (...)` CTEs: `source` / `renamed` / `final`.
  A CTE does one thing.
- Reference upstream with `{{ ref() }}` / `{{ source() }}` only. No hard-coded
  schema names.
- Cross-database functions go through the macros in `dbt/macros/` so the same
  model compiles on DuckDB and BigQuery. Do not inline dialect-specific JSON
  extraction in a model.
- Prefer `qualify` / window functions over self-joins for "latest event per id".

### Naming
- `stg_cala_<entity>` — staging, one per source event stream
- `dim_<noun>` — dimensions (SCD-2 where history matters)
- `fct_<noun>` — facts at a stated grain
- `rpt_<noun>` — reports shaped for a human reader
- `assert_<invariant>` — singular tests; a test's name states the invariant it proves

### Tests
- Generic tests (`unique`, `not_null`, `accepted_values`, `relationships`) go in `schema.yml` next to the model.
- Singular tests in `dbt/tests/` encode accounting invariants. Each one has a
  header comment explaining the invariant and what a failure would mean.
- A test that fails against the committed seeds is a finding, not something to
  loosen. Write it up in the README.

### Commits
- Conventional commits: `feat(scope):`, `fix(scope):`, `test:`, `docs:`, `chore:`.
- Scope is the layer: `fixtures`, `staging`, `marts`, `tests`, `ci`, `mcp`, `extract`, `erasure`, `quality`.
