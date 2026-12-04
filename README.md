# cala-warehouse

A portable dbt package for modelling event-sourced ledger data from the Galoy
stack ([`es-entity`](https://github.com/GaloyMoney/es-entity) /
[`cala-ledger`](https://github.com/GaloyMoney/cala)), with a DuckDB harness so
the whole package builds and tests locally from committed seeds in a few
seconds, with no cloud credentials.

The models are competent, ordinary work. The point of the package is the
**tests**: a reconciliation suite that independently recomputes every balance
from raw double-entry lines and proves it equals what cala itself persisted.

```sh
make install   # uv sync
make build     # dbt seed, then dbt build: 17 seeds, 27 models, 136 tests, ~10s
make mcp       # read-only MCP server (stdio) over the marts; see "MCP server" below
make extract   # land the same 17 tables from a live cala Postgres; see "Extraction" below
make erase ARGS="account <uuid> --reason DSAR-42 --with-entries"   # see "Erasure propagation"
make quality   # refresh the KPI marts (pass rate, freshness, drift); see "Quality KPIs" below
```

## What it proves

The seeds are not invented. They are cala-ledger's own Postgres tables, dumped
after running cala's integration suite (`fixtures/generate.sh`, provenance in
[`fixtures/MANIFEST.md`](fixtures/MANIFEST.md)). Against those seeds:

| control | what it checks | result |
|---|---|---|
| `assert_debits_equal_credits` | per (transaction, currency): Σ debits = Σ credits | passes, 563 transactions |
| `assert_debits_equal_credits_per_layer` | the same, per (transaction, currency, **layer**) | passes; cala does not document this stricter invariant, but its template code enforces it |
| `assert_no_sequence_gaps` | per entity id, `sequence` is 1..n with no gaps, on all six event streams | passes; a completeness control |
| `assert_balance_history_complete` | per (journal, account, currency), the landed balance history versions are exactly 1..n with n = cala's `latest_version`: no gap, no duplicate, no key on one side only | passes on 1,797 keys, 3,340 versions; the completeness control for the by-version load |
| `assert_balances_reconcile` | balances rebuilt from entries = cala's `cala_current_balances`, full grain, exact decimals, zero tolerance | passes on 2,643 (journal, account, currency, layer) rows |
| `assert_account_set_balances_reconcile` | cala's account-set balances = our rollup through the recursive membership closure | passes on 78 set balance rows |
| `assert_erased_entities_hold_no_personal_data` | every entity in the erasure log holds no value in its personal fields, in staging, marts, raw state tables and outbox payloads | passes; empty on the seeds, exercised in CI after an erasure |
| `assert_entries_match_their_template` | every posted line is the entry at its position in the template version that produced it, every template entry produced a line, and every field the template states as a constant equals the posted value | passes on 3,286 lines of 563 transactions, 41 template versions |
| `assert_membership_history_matches_current_closure` | the open intervals of the membership history = the current closure, path for path, one open interval per path | passes on 280 paths (282 history rows; 2 closed by the one removal) |

Plus a trial balance (`rpt_trial_balance`) whose `difference` column is zero on
all 101 (journal, currency, layer) rows, enforced by a test.

## Why this exists

`es-entity` gives every entity a mutable current-state table and an
append-only `*_events` stream with `UNIQUE(id, sequence)`. cala publishes a
typed outbox on top. That is a very good ingestion surface, and the ledger is
the part of the stack with the least warehouse modelling. In particular
nothing downstream *recomputes* balances; cala's own projection is ingested
and trusted. Two independent computations of the same number from the same
entries, compared with zero tolerance, is the control this package adds.

Everything here applies to any service on the es-entity stack, not only cala.

## Layout

```
fixtures/
  generate.sh          run cala's test suite in Docker, dump 17 tables to CSV
  manifest.sh          write MANIFEST.md (cala version, test results, row counts)
  schema.sh            dump the DDL of those tables from cala's migrations
  schema.sql           the committed DDL; the extractor tests recreate cala from it
  seed/*.csv           the committed seeds (12 MB)
dbt/
  dbt_project.yml      seeds typed per table; UUIDs as strings, JSON as strings
  profiles.yml         targets: duckdb (default), bigquery
  macros/cross_db.sql  json_string / json_decimal / unnest_json_array / ... dispatch per adapter
  macros/cel.sql       cel_literal(): the value of a template field whose CEL source is one constant
  macros/quality.sql   on-run-start / on-run-end hooks that record every invocation
  models/staging/      one model per event stream + the outbox + cala's balances
                       + stg_quality_*: what the hooks recorded
  models/marts/        dims, facts, trial balance, tx templates, the erasure log, the quality KPIs;
                       every column described in marts.yml
  tests/               the nine controls above
mcp/
  cala_mcp/            the MCP server: manifest reader, read-only DuckDB, tools
  tests/               pytest over the built warehouse, incl. reconcile() == []
extract/
  cala_extract/        the extractor: outbox-driven dlt source (balance history by version), Postgres fixture loader, CLI;
                       erasure.py + erase.py: forget propagation and the cala-erase CLI
  tests/               pytest against a Postgres holding cala's DDL and the seeds
scripts/benchmark_incremental.py
.github/workflows/ci.yml   build: dbt seed + build; mcp-tests: the same, then pytest;
                           extract: Postgres service, extractor tests, then dbt + MCP on extracted tables
```

### Lineage

```mermaid
flowchart LR
  PG[(cala Postgres)] -->|cala-extract: outbox-driven, history by version| raw
  subgraph raw [raw: cala tables]
    JE[cala_journal_events]
    AE[cala_account_events]
    SE[cala_account_set_events]
    OB[cala_persistent_outbox_events]
    TE[cala_transaction_events]
    TT[cala_tx_template_events]
    EE[cala_entry_events]
    CB[cala_current_balances]
    BH[cala_balance_history]
  end
  BH -.-> history_complete{{assert_balance_history_complete}}
  CB -.-> history_complete
  JE --> stg_cala_journals
  AE --> stg_cala_accounts
  SE --> stg_cala_account_sets
  OB --> stg_cala_account_set_members
  OB --> stg_cala_entry_announcements
  TE --> stg_cala_transactions
  TT --> stg_cala_tx_templates
  EE -->|incremental| stg_cala_entries
  CB --> stg_cala_balances
  stg_cala_accounts --> dim_accounts
  stg_cala_account_set_members --> dim_account_set_members --> dim_account_sets
  stg_cala_account_set_members --> dim_account_set_members_history
  stg_cala_account_sets --> dim_account_sets
  stg_cala_entries --> fct_entries
  stg_cala_transactions --> fct_entries
  stg_cala_entry_announcements -->|outbox_sequence| fct_entries
  fct_entries --> fct_transactions
  stg_cala_tx_templates --> dim_tx_template_entries --> dim_tx_templates
  stg_cala_tx_templates --> dim_tx_templates
  dim_tx_templates -->|tx_template_version| fct_transactions
  dim_tx_template_entries -.-> matched{{assert_entries_match_their_template}}
  fct_transactions -.-> matched
  fct_entries -.-> matched
  fct_entries --> fct_account_balances --> rpt_trial_balance
  fct_account_balances -.-> reconcile{{assert_balances_reconcile}}
  stg_cala_balances -.-> reconcile
  dim_account_set_members -.-> reconcile_sets{{assert_account_set_balances_reconcile}}
  fct_account_balances -.-> reconcile_sets
  dim_account_set_members_history -.-> history{{assert_membership_history_matches_current_closure}}
  dim_account_set_members -.-> history
  dim_account_set_members_history -.->|as-of set control| asof[[MCP reconcile with as_of]]
  fct_entries -.-> asof
  EL[cala_erasure_log] --> stg_cala_erasures --> fct_erasures
  stg_cala_erasures -.->|re-select erased ids| stg_cala_entries
  stg_cala_erasures -.-> erased{{assert_erased_entities_hold_no_personal_data}}
  subgraph quality [quality: written by the hooks after every run]
    QT[dbt_test_results]
    QC[model_row_counts]
    QF[source_freshness]
  end
  QT --> stg_quality_test_results --> fct_test_results --> rpt_quality_kpis
  QC --> stg_quality_row_counts --> fct_row_count_drift --> rpt_quality_kpis
  QF --> stg_quality_freshness --> rpt_quality_kpis
```

## The source contract, in three rules

1. **Event streams are append-only and keyed on `(id, sequence)`.** Loading
   them incrementally is safe and idempotent. `stg_cala_entries` does this
   with a **per-id** watermark: every entity starts at sequence 1, so a global
   `max(sequence)` would silently drop every entity created after the first
   load.
2. **Current-state tables mutate in place.** A sequence watermark is wrong for
   them; replace or snapshot. This package only reads them for cala's own
   balance projection, which is treated as an external number to reconcile
   against, never as a source of truth to build on.
3. **The balance grain is `(journal_id, account_id, currency, layer)`.**
   Settled, pending and encumbrance are separate ledgers sharing an account.
   Summing across layers without saying so is a bug. `units` is
   `DECIMAL(38, 18)` on DuckDB and `BIGNUMERIC` on BigQuery; it is never a
   float anywhere in the pipeline.

## Models

**Staging** (`stg_cala_*`): one row per event. The event JSON is unpacked into
typed columns through the macros in `dbt/macros/cross_db.sql`, so the same
model compiles on DuckDB and BigQuery. `context` is kept on every row as
`event_context`: es-entity propagates request / trace / actor metadata into
it, so a warehouse row can be traced to the originating API call. (cala's test
suite sets no context, so the column is null in the fixtures.)

Account-set membership is not an entity event in cala; adds and removes exist
only on the outbox (`AccountSetMemberCreated` / `Removed`), so
`stg_cala_account_set_members` reads the outbox. So does
`stg_cala_entry_announcements`: one row per `EntryCreated`, the entry's
outbox sequence, i.e. its place in cala's posting order. An entry's
`recorded_at` cannot give that order (it can be backdated, and the outbox
row announcing it carries the same backdated date).

`stg_cala_tx_templates` stages cala's posting rules. Every field of a
template is CEL source evaluated per posting (`decimal('100')`,
`params.sender`, `SETTLED`); staging keeps the params, the transaction header
and the entries as JSON text and unpacks the header's six expressions.

**Marts:**

- `fct_entries`: one row per double-entry line, with `debit_units` /
  `credit_units` split out so everything downstream is a plain sum, and
  `outbox_sequence`, the position of the posting in cala's write order.
- `fct_transactions`: one row per transaction with entry counts, an
  `is_balanced` flag and `tx_template_version`, the template version it was
  posted with (cala does not record it; see the findings).
- `fct_account_balances`: rebuilt from `fct_entries` at the full grain, signed
  by the account's normal balance side. Independent of cala's projection.
- `rpt_trial_balance`: per journal, currency and layer: total debits, total
  credits, difference.
- `dim_accounts`: SCD-2. The event stream *is* the change history, so there
  is no column diffing; cala's `fields` array on each `updated` event is
  surfaced as `changed_fields`.
- `dim_account_set_members`: membership replayed from the outbox, then a
  recursive walk to the transitive closure. A set can have several parents,
  so it is a DAG: `path` is part of the grain and the walk refuses to
  re-enter a set already on its path. The fixtures reach depth 16.
- `dim_account_set_members_history`: the same closure over time, one row per
  (set, member, path, `valid_from_sequence`). The outbox changes of each
  (set, member) become intervals (an add opens one, the next remove closes
  it, a change that does not flip the state is dropped), and the recursive
  walk joins only edges whose intervals overlap, so a path holds on the
  intersection of its edges. The bounds are outbox sequences; the
  `recorded_at` of the opening and closing change is carried alongside. Its
  open rows are `dim_account_set_members`, which
  `assert_membership_history_matches_current_closure` checks.
- `dim_account_sets`: one row per set with depth, parent and descendant counts.
- `dim_tx_templates`: SCD-2, one row per template version with its params
  and transaction-level CEL, `valid_from` / `valid_to` on the event's
  `recorded_at`. The version is the event sequence, as in cala's posting
  path.
- `dim_tx_template_entries`: one row per (template, version, entry
  position), the JSON array exploded through `unnest_json_array` (WITH
  ORDINALITY on DuckDB, WITH OFFSET on BigQuery). Each field's CEL source,
  and its value where the source is one constant (`cel_literal`), so a posted
  line is checked against its template in SQL without evaluating CEL.

## Findings from the fixtures

Things the tests surfaced that were not in the design brief:

- **Debits = credits holds per layer.** cala only documents the invariant per
  (transaction, currency). The stricter per-(transaction, currency, layer)
  test passes on every fixture transaction, so it ships as a test. Reading
  the template code for `explain_transaction` showed why: `prep_entries`
  (`cala-ledger/src/tx_template/mod.rs`) totals a transaction's entries per
  (currency, layer) and refuses it unless every total is zero. It is
  enforced at posting, not only empirical.
- **Set rollups are journal-scoped.** An account can be a member of sets in
  different journals, and cala only rolls a posting into ancestor sets in the
  posting's journal. The first version of the set reconciliation assumed sets
  and members share a journal and reported six phantom balances; cala's own
  test `a_multi_journal_batch_does_not_cross_ancestor_sets_between_journals`
  is what produced them. The test now scopes the rollup to the set's journal.
- **`dbt build` alone races on a fresh database.** Staging reads seeds through
  `source()`, which dbt does not order after seed loading. `make build` runs
  `dbt seed` first, then `dbt build --exclude resource_type:seed`.
- **A membership change never moves a set balance.** cala refuses to add or
  remove a member that has balance history in the set's journal, so a set's
  balance is the sum of the entries posted while their account was inside
  it. Evidence and what it means for `reconcile(as_of)` in "Finding:
  membership changes move no balance" below.
- **No encumbrance-layer entries** occur in cala's suite; only settled and
  pending. The layer is modelled and tested but not exercised by data.
- **`recorded_at` is not a cursor.** It is caller-supplied or transaction
  start time (see "Extraction"); 12 fixture entry events are dated a year
  before they were written. The outbox `sequence` is the cursor, and obix
  keeps it gap-free.
- **The outbox is not a complete change signal for templates.** One fixture
  template has two `initialized` events and one outbox row, and the outbox
  enum has no `TxTemplateUpdated`. Templates are immutable and tiny, so the
  extractor replaces that stream instead of keying it. The second event is
  not cala's: cala has no API to change a template (`TxTemplateEvent` has one
  variant). Its own test
  `a_stale_template_cache_is_refreshed_via_the_fence_version_check` inserts
  sequence 2 by SQL, with the transaction description set to the constant
  `'refreshed-body'`, to simulate an update; the outbox never heard of it
  because cala never wrote it.
- **A template's version is its event sequence, and a transaction does not
  record it.** cala writes `values.version = 1` on every template; the
  version its posting path re-checks, and posts with, is
  `max(sequence)` of the template's events (`posting/repo.rs`). Both events
  of the template above say version 1 and differ in body, and a transaction
  was posted with each: the one before the insert has no description, the
  one after says `refreshed-body`. A transaction carries `tx_template_id`
  only, so `fct_transactions.tx_template_version` attributes it: the
  template's only version (every other fixture template, and every template
  cala's API can make), else the version valid at the transaction's
  `created_at`. On the fixtures that puts the two transactions on versions 1
  and 2, which is what their descriptions say. With a caller-supplied clock
  the time attribution is best effort; no version valid at `created_at`
  leaves it null and the control reports it.
- **Lines match their template by position.** `prep_entries` gives the line
  built from the n-th template entry `sequence` n. On the fixtures all 3,286
  lines pair one-to-one with a template entry on `entry_sequence =
  entry_position`, none left over on either side, and every field the
  template states as a constant agrees with the posted line: `entry_type` and
  `direction` on all 3,286, `layer` and `currency` on 3,254, `units` on 3,240,
  the account on the one line whose template names it (`uuid('...')`); the
  rest come from params. `entry_type` is unique within every fixture template
  too, but only by convention, so nothing matches on it.
- **A snapshot's xmax is not a marker.** It is "latest completed xid + 1",
  and a running transaction can sit at or above it; the first version of
  the abandonment proof used it and passed while a transaction was still
  open. The marker is a real xid taken by an auto-commit statement after
  the snapshot, as obix does it.
- **A version watermark alone cannot see a restore.** If cala's database is
  restored to an earlier point and posts again, a balance soon has a
  `latest_version` above the one the warehouse landed, and "fetch the
  versions above it" would append the new timeline to the old one without
  a sound. So the extractor also checks the seam: the row the warehouse
  holds at its watermark must still be the source's row at that version
  (same `latest_entry_id`). On the seeds every one of the 3,340 history
  versions was written by an entry the outbox announced, and every key holds
  exactly 1..`latest_version`, which is what makes both the seam and the
  completeness control sound.

## Incremental vs full refresh

`scripts/benchmark_incremental.py` loads the same seeds four ways. Numbers from
a laptop; `model time` is dbt's execution time for the one model, `dbt wall`
includes dbt start-up.

| run | rows in table | rows written | model time (s) | dbt wall (s) |
|---|---:|---:|---:|---:|
| full refresh, first half (`entries_as_of`) | 1832 | 1832 | 0.28 | 8.1 |
| incremental, second half | 3286 | 1454 | 0.30 | 8.8 |
| full refresh, all events | 3286 | 3286 | 0.34 | 5.3 |
| incremental, no new events | 3286 | 0 | 0.31 | 5.2 |

At 3,286 rows nothing is slow, so wall time proves little. What the table
does show is the shape of the pattern: the incremental path writes exactly
the rows that are new (1,454, then 0) and the per-id watermark picked up the
second batch correctly. Its cost scales with new events, not with history.
This is only valid because `cala_entry_events` is append-only; the mutable
current-state tables must still be replaced.

## Extraction

`make extract` lands the same 17 tables from a live cala Postgres into the
`raw` schema the staging models read, so the package runs on real data with
nothing changed downstream. It is a small [dlt](https://dlthub.com) source
(`extract/cala_extract/`), the extraction tool lana's platform already uses,
with three load paths that follow the shape of each table: the append-only
streams are merged from the outbox cursor, the append-only balance history
is merged by version, and the mutable state tables are replaced.

### Why the outbox is the cursor

The obvious incremental design, a watermark on `recorded_at`, is wrong for
es-entity tables, and it took reading the source to see why:

- `recorded_at` is written as `COALESCE($caller_supplied, NOW())`
  (`es-entity-macros/src/repo/create_fn.rs`). The application can backdate
  it, and cala's own tests do: the fixtures hold entry events dated
  2025-01-01 that were written on 2026-09-06. `NOW()` is also transaction
  *start* time, so even un-backdated rows do not commit in `recorded_at`
  order (142 inversions in the fixture outbox). A time cursor misses rows.
- The `*_events` tables have no other candidate: `sequence` restarts at 1
  per entity.
- The outbox's `sequence` is the one monotonic cursor in the schema: a
  `BIGSERIAL` primary key with `CACHE 1`, and obix (cala's outbox library)
  keeps it gap-free by inserting `payload NULL` placeholder rows for
  sequences whose transaction rolled back, after proving through the xmin
  horizon that no writer still owns them (`obix/src/out/gap_fill.rs`).
- Every entity write is announced on the outbox in the same transaction,
  with the entity id in the payload. On the seeds the coverage is complete:
  no id in any keyed stream is missing from the payloads that stream
  listens to (`test_every_stream_id_is_announced_on_the_outbox`).

So the extractor reads the outbox from its watermark, collects the entity
ids the payloads name, fetches those entities' `*_events` rows by key, and
merges on `(id, sequence)`. Two details from the source shaped the mapping:
an account set's backing account gets no `account_created` of its own (the
set's payload announces it), and `tx_template_events` is replaced rather
than keyed because the outbox has no `TxTemplateUpdated` variant and the
fixtures contain a template with two `initialized` events for one outbox row.

### The balance history, by version

`cala_balance_history` (one row per version of every (journal, account,
currency) balance, 3,340 rows against 1,797 current balances on the seeds)
is append-only too, but neither cursor above works for it: the outbox
announces no balance write (its payload types are entries, accounts,
transactions, sets, memberships, journals and templates), and `recorded_at`
is `NOW()`, transaction start time. What does work is the table that
records each key's latest version. cala writes a history version and
`cala_current_balances.latest_version` in one statement (`INSERT ...
RETURNING` feeding the upsert), and serialises the writers of one balance
with an advisory lock held to commit, so a snapshot that shows version n of
a key shows 1..n. Hence a third load path, *versioned*
(`tables.Versioned`), next to the streams and the state tables:

- **The watermark is per key and follows the warehouse:** the highest
  version of each (journal, account, currency) already landed, read from
  the destination before the snapshot with one portable aggregate through
  dlt's sql client. A wiped file or `--full-refresh` starts over with one
  scan, as for the outbox.
- **The driver decides what to read.** In the snapshot,
  `cala_current_balances` is compared with the landed watermarks, passed as
  parallel arrays (`unnest(uuid[], uuid[], varchar[], int8[], text[])`; the
  snapshot is read-only, so no temp table). A key whose `latest_version` is
  the landed one needs nothing, and history is not read for it: a quiet run
  queries no history at all. The other keys' versions are fetched by key:
  all of a key never landed, the versions above the landed one for a key
  that moved on. Merged on `(journal_id, account_id, currency, version)`.
- **The seam is checked, and a diverged source is never merged over.** The
  landed version of a key that moved on is fetched once more and must still
  be the same row upstream (same `latest_entry_id`; for a key that did not
  move, `latest_values.entry_id` on the driver says the same). A key the
  warehouse holds a later version of (`ahead`), a key the source no longer
  has (`missing`) or a seam that does not match (`rewritten`) means the
  source was restored or rewritten under the warehouse: nothing is loaded
  for that key, the run reports it (`diverged`, `diverged_keys` in the
  summary and `--json`, a `DIVERGED` line in the text), and `--verify`
  fails even where the counts happen to agree. Healthy keys still load.
  `--full-refresh` realigns the warehouse with the source once someone has
  decided that is right; the extractor never deletes landed history itself.

`assert_balance_history_complete` is the dbt side of the same contract: per
key, the landed versions are exactly 1..`latest_version`. An `ahead` or
`missing` key fails it too, because the current balances are replaced from
the source while the history keeps what was landed.

### What one run does

1. Open one `REPEATABLE READ, READ ONLY` transaction and take an xid marker
   the way obix's `abandonment_marker` does. Everything below is read from
   that snapshot, so the streams, the balance history and the replaced
   state tables describe the same instant and the reconciliation controls
   hold after every run, not only when cala is idle.
2. Stream `outbox where sequence > watermark`, page by page; per page, fetch
   the announced entities' events. Land the outbox rows themselves too.
3. Replace the 10 state tables; load the balance history by version.
4. Advance the watermark only across a contiguous run of sequences. For a
   hole below the highest sequence seen, apply obix's proof in a fresh
   transaction: if `pg_snapshot_xmin(pg_current_snapshot()) > marker`, every
   transaction that could own the hole has ended; a sequence still absent
   is abandoned and skipped, one that appeared meanwhile is a late commit
   and the watermark stops before it. If the horizon has not passed, stop
   at the hole. Rows beyond a hole are still landed (they were in the
   snapshot) and re-read next run, which is harmless because the merge is
   idempotent.
5. With `--verify`, count every table in the snapshot and compare with the
   destination after the load.

`extract/tests/` runs all of this against a Postgres that holds cala's real
DDL (`fixtures/schema.sql`, dumped from cala's migrations) and the seeds:
the first load equals the seeds row for row with the seed column types; a
second run loads zero stream rows and zero balance history rows; a
half-then-half load lands exactly the withheld rows (2,607 outbox rows,
2,166 entry events, and the 2,172 balance versions those entries wrote:
the fixture loader holds back every history version written by an entry
announced after the cutoff and rolls `cala_current_balances` back to match,
so 1,225 keys appear between the runs and 14 move on); a key that appears
between runs lands whole, a key that moves on lands only its new versions
and its landed rows keep their load id; a quiet run never queries the
history table; a source rewritten at the landed version, restored below
it, missing a key, or rewritten and then written past is reported per key,
fails `--verify` and loads nothing for those keys while a healthy key still
loads, and `--full-refresh` realigns; a warehouse whose history the
previous extractor replaced continues by version, loading nothing it
holds; an uncommitted transaction holding sequence N+1 stalls the
watermark at N while N+2 still lands, and the commit is picked up next
run; burnt sequences are proven abandoned and skipped; a placeholder row
loads and announces nothing; a wiped DuckDB file starts over from 0 (the
watermarks follow the warehouse, not dlt's local state); seed tables in
the way are refused unless `--full-refresh` drops them.

| run | wall (s) | outbox rows | entry events | balance history (by version) |
|---|---:|---:|---:|---:|
| first load, outbox 1..2600 | 2.4 | 2600 | 1120 | 1168 |
| incremental, 2601..5207 | 2.8 | 2607 | 2166 | 2172 |
| incremental, nothing new | 1.7 | 0 | 0 | 0 |

(Median of three runs on a laptop-class container against a local
Postgres 18; the balance history column is the rows each run actually
loaded, which is also what `rows_loaded` reports.) The streams and the
balance history cost what is new; the 10 state tables cost what they are,
and the biggest of those is now `cala_entries` (3,286 rows).

### Using it

```sh
CALA_PG_URL=postgres://...   # a role with SELECT on the cala tables
make extract                 # cala-extract --verify, into dbt/cala_warehouse.duckdb
make build-extracted         # dbt build --exclude resource_type:seed
make mcp-test                # the MCP suite over the extracted warehouse
```

`cala-extract --full-refresh` drops the landed tables and the watermarks;
it is also how a warehouse whose balance history `DIVERGED` from a
restored source is realigned, after the restore has been understood.
`--destination bigquery` lands in a BigQuery dataset with the same names
(env vars as in `profiles.yml`; `uv sync --group bigquery`; untested against
a live project, like the dbt target). `make fixture-pg` starts a Docker
Postgres loaded with the seeds for local runs of `make extract` and
`make extract-test`. Seeds and extraction both land `raw.cala_*`, so
`make clean` between `make build` and `make extract`; the extractor refuses
to load over seed tables and says so.

No orchestrator: run it from cron, Dagster, or a GitHub Action. Every run
is idempotent.

## Erasure propagation

An append-only warehouse does not forget. es-entity keeps personal data out
of the durable event stream (`Forgettable<T>` fields live in a
`_forgettable_payloads` row and serialise as `null`, so `forget()` can delete
the payload and leave the events intact), but **cala declares no forgettable
field**: whatever an application writes into an account's, transaction's or
entry's `name`, `description`, `external_id` and `metadata` is durable in
cala and lands here three times: in the event JSON, in the current-state
table, and in the outbox payload that announced the write. `cala-erase` and
the extractor together are the warehouse's `forget()`.

**An erasure is targeted deletion.** For one entity, the personal fields
above are set to null in every landed copy: its events, its state row, the
outbox payloads naming it. Nothing else changes: no entry, amount, id,
sequence or timestamp is touched, so the reconciliation controls hold after
an erasure exactly as before; the new control
`assert_erased_entities_hold_no_personal_data` proves the erasure itself,
looking at every place a value could survive (staging views, the marts that
carry the fields, the raw state tables, the outbox payloads). It is the
warehouse-side counterpart of es-entity's `verify_forgotten`.

**Three ways an erasure starts**, one log:

| source | how |
|---|---|
| `forget_event` | es-entity's convention is to stage an empty `Forgot {}` before `forget()`, so the erasure is on the stream and the outbox announces it. Every `cala-extract` run looks for `event_type = 'forgot'` (configurable, `--forget-event-types`) among the rows it just landed and erases the entity. cala emits no such event today; the mechanism is there for the services that do. |
| `operator` | `cala-erase account <uuid> --reason DSAR-42 --requested-by ops`, for the data-subject request that arrives out of band. `--with-entries` cascades to the entries posted to the account (their description and metadata), logged as `cascade` rows with `cascade_of` set. |
| `reapply` | Not a request: the extractor re-applying every erasure on record to the rows a run just landed. |

**An erasure is a standing fact, not an UPDATE.** cala still holds the data,
every run replaces the 10 state tables from it, and a re-announced entity has
its events re-merged. So after each load the extractor re-applies the log to
exactly the rows that run landed (by `_dlt_load_id`), and when that redacts
something again it says so: a `reapply` row in the log is the audit trail of
"upstream still holds this and we scrubbed it again". `--full-refresh` drops
the raw tables but never the log (it is its own dlt source) and re-applies
it after the reload.

**The log** (`raw.cala_erasure_log`, append-only, surfaced as `fct_erasures`
and through the MCP `erasures` tool) records what was erased (table, fields,
rows matched and redacted) and why (source, requester, reason, run id),
never the values. No hash of the erased data is kept either: a salted hash
of a name is still a name to anyone with a dictionary.

**Re-materialising.** The staging views read the redacted rows at once; the
marts are tables and do not. `make erase ARGS=...` runs `cala-erase` and then
`dbt build`, which rebuilds them and runs the control. `stg_cala_entries` is
incremental with a per-id watermark, so an erased entry (below the watermark,
redacted in place) is re-selected from the log on every run and replaces the
stale row on its unique key.

```sh
make erase ARGS="account 01a07757-... --reason DSAR-42 --requested-by ops --with-entries"
make erasures              # the log
uv run cala-erase reapply  # re-redact every logged erasure on every row, e.g. after a manual reload
```

Tested in `extract/tests/test_erase.py`: every copy is redacted and the
accounting rows are byte-for-byte unchanged; a cascade reaches every entry of
the account and none of its amounts; a repeat request is logged and redacts
nothing; the next extraction re-lands the name from cala's `cala_accounts`
and the run redacts it again with a `reapply` row; an `updated` event
re-merges the account's events and they are redacted again, new event
included; a full refresh keeps the log; a `forgot` event on the stream is
honoured on the run that lands it and never filed twice. CI erases an account
with its entries on the extracted warehouse, rebuilds, extracts again and
rebuilds, with the nine controls green throughout.

### Templates are not personal data

A tx template is the posting rule itself: params, and CEL source for each
field of the transaction and its entries. It is written by the application
that configures the ledger, shared by every transaction posted with it, and
keyed by an id no erasure request names; it holds an expression like
`params.sender`, not anyone's value. So templates are not in `KINDS`, and
`stg_cala_tx_templates`, `dim_tx_templates` and `dim_tx_template_entries`
are not holders in the erasure control. The one place a template can carry
text into a transaction is a constant (`'refreshed-body'` above), and a
constant is by construction the same for everyone the template posts for.
`explain_transaction` shows the template's expression and the transaction's
value side by side and takes the value only from `fct_transactions` /
`fct_entries`: an erased description or metadata comes back null, never
filled in from the template. An application that writes a person's name
into a template constant is outside this policy, and outside what an
erasure of that person's transactions can reach.

### Finding: cala has no forgettable fields

`grep -r Forgettable cala/` finds nothing, and none of cala's 17 tables is a
`_forgettable_payloads` table. Every value in cala's event JSON is durable
upstream, so the warehouse cannot rely on the source to forget and must keep
the erasure as its own standing policy. The design here is generic over
es-entity's contract (event stream + state table + outbox), so it applies
unchanged to a service that does use `Forgettable<T>`: there the payload
tables are simply never extracted (they are not in `ALL_TABLES`), and the
`forgot` event is what triggers the redaction of anything the application
still put in plain fields.

## MCP server

`make mcp` starts a [Model Context Protocol](https://modelcontextprotocol.io)
server over the DuckDB file dbt produces, so an agent can ask ledger
questions in ledger terms instead of writing SQL against tables it has to
guess the meaning of. Eight read-only tools:

| tool | answers |
|---|---|
| `describe_model(name)` | columns with descriptions and data types, grain, upstream / downstream models and tests, all from `dbt/target/manifest.json` |
| `list_models()` | every model with its grain and one-line description |
| `trial_balance(journal_id, as_of=None)` | `rpt_trial_balance` for one journal; with `as_of`, recomputed from `fct_entries` where `recorded_at <= as_of` |
| `explain_account_balance(account_id, currency, layer, journal_id=None, limit=200)` | the `fct_account_balances` row(s) and the ordered entry chain with running debit, credit and signed totals, plus cala's own figure for the grain |
| `explain_transaction(transaction_id)` | the `fct_transactions` row; the template version it was posted with (code, params, transaction- and entry-level CEL from `dim_tx_templates` / `dim_tx_template_entries`); the posted lines in order with account code and name, each matched to its template entry by position and checked against every constant the template states; lines or template entries that do not pair up; debits, credits and a balanced flag per (currency, layer) |
| `reconcile(as_of=None, limit=500)` | the leaf and account-set reconciliation controls; `mismatches` is empty when green. With `as_of`, cala's side comes from `cala_balance_history`, and an entry rolls into the sets its account was in when it was posted (`dim_account_set_members_history` at the entry's `outbox_sequence`) |
| `erasures(entity_id=None, limit=100)` | the erasure log from `fct_erasures`: what was redacted, on whose request, and how often a later run had to redact it again |
| `quality_kpis(last_n=10)` | the last runs of `rpt_quality_kpis` (pass rate, controls, freshness lag, drift); `latest_not_passed_tests`, every test the latest recorded run did not pass (fail, error, warn, skipped); and that run's drift outliers |

Rules the server keeps:

- **Grounded in the manifest.** Model names, relation names, columns, grain
  (`config.meta.grain`) and even the allowed values of `layer` come from
  `manifest.json`. A query cannot name a column the yml does not declare; if
  the manifest is missing the tool says so and stops.
- **Read-only by construction.** DuckDB is opened `read_only=True`, there is
  no SQL tool, and the parameters above are the whole surface.
- **Decimals stay decimals.** `DECIMAL(38,18)` values are returned as exact
  strings, never floats.

Point an MCP client at `uv run cala-mcp` with the repo as working directory
(`CALA_WAREHOUSE_MANIFEST` / `CALA_WAREHOUSE_DUCKDB` override the paths).
`make mcp-test` runs the suite; CI's `mcp-tests` job does the same after
`make build`.

### Finding: as-of reconciliation and backdated entries

`reconcile(as_of=...)` compares entries by their `recorded_at` with the
balance version cala had written by the same instant. Eight fixture grains
carry entries recorded with a 2025 timestamp (cala's tests post with explicit
dates) while cala wrote their balances on the day the fixtures were dumped.
Any `as_of` between those two instants reports them as `missing_in_cala`,
and the tool's caveats say so. That is not a bug in either side; it is the
difference between an event's timestamp and the time its projection was
written, and a production as-of comparison has to pick one axis and
snapshot both sides on it.

The same axis has a second, narrower gap. cala versions a balance in the
order postings take its lock and dates each version with the posting's own
`recorded_at`, its transaction start. In the fixture journal that cala's
concurrency test writes, 153 of the 3,340 history versions (12 grains) are
dated earlier than a lower version of the same balance, by up to 0.96 s. A
cutoff inside such a window takes a version that already holds a posting
dated after the cutoff: as of `2026-09-06T15:30:26.715820` the leaf control
reports 12 `amount_mismatch` rows. On this axis cala never held "the entries
dated up to T" in that window, so neither side is wrong. An as-of on the
outbox sequence would have neither gap; it is not built.

A scan of 450 cutoffs (every set balance write and the instant before it,
every membership change and 1 µs either side, every backdated entry date,
the start, middle and end of every concurrent window, two even grids),
on the seeds and again on the extracted warehouse after CI's erasure, gives
the same picture both times:

| leaf mismatches at the cutoff | explained by | cutoffs |
|---|---|---:|
| 0 | | 90 |
| 2 to 8 | backdated entries (8 grains) | 323 |
| 6 to 18 | concurrent postings (12 grains, one journal) | 37 |

The set control reports no mismatch at any of the 450, with the membership
at posting described next and with the closure as of now that it replaces.
No backdated entry and no concurrent window touches a set member in the
fixtures; a set would show both through its member.

### Finding: membership changes move no balance

`reconcile(as_of)` needs to know what a membership change does to a set's
balance: if cala folded a joining member's balance into the set, the as-of
rollup would be the members' balances at T through the membership valid
at T; if it does not, each entry belongs to the membership in place when
it was posted. cala does neither of the first: it forbids the case.

- **The source.** At the commit the fixtures were generated from
  (`a6f9da11`, cala-ledger 0.26.2-dev), `add_member_in_op` and
  `remove_member_in_op` (`cala-ledger/src/account_set/mod.rs`) both call
  `assert_member_history_empty_in_op`, which fails with
  `MemberHasBalanceHistory` if the member has any `cala_balance_history` or
  `cala_entries` row in the set's journal
  (`balance/repo.rs::member_has_balance_history_in_op`). Its comment: the
  rollup "only folds in a member's activity from the point it joins, so
  pre-existing balance would be silently dropped, and the symmetric remove
  case has no safe unfold path either, so we forbid both." cala's own tests
  `add_member_errors_when_member_has_history` and
  `remove_member_errors_when_member_has_history` ran when the fixtures were
  generated; a refused change leaves no outbox row.
- **Order.** Posters take a SHARED advisory lock on their entry accounts
  before they read set mappings; the guard takes EXCLUSIVE on the member
  (`balance/mod.rs`, "the attach fence"). A posting that starts after an add
  waits and then sees the new membership; an add during an in-flight first
  posting is refused. So for one account the outbox sequence is the order
  cala applied its postings and its membership changes.
- **The data.** All 97 adds: the member had no balance history and no
  entry in the set's journal before the add (21 got history later, 16 got
  entries, all after). The one removal (an account leaves `SET ONE` at
  outbox sequence 265 and joins its parent directly at 266) is of an
  account that never posted. Each of the 54 set balance versions (15 sets)
  names a `latest_entry_id` posted to an account inside the set, so no
  version was written by a membership change, and no set has a balance
  dated before its first member joined.
- **Before cala 0.15.0** (PR #697, April 2026) it was the other way:
  `add_member` posted synthetic `ACCOUNT_SET_ADD_MEMBER_*` entries carrying
  the member's balance to the set's own account and `remove_member` posted
  `ACCOUNT_SET_REMOVE_MEMBER_*`. The fixtures have none (no entry posts to
  a set account). A warehouse fed by an older cala would see them as entries
  on set accounts, which this package does not model.

So a set's balance is the sum of the entries posted while their account
was inside it, and because no account joins or leaves with history, that
is every entry of the accounts inside it now: the current-closure control
holds on the seeds for that reason. `reconcile(as_of)` rolls each entry
recorded by the cutoff into the sets whose path in
`dim_account_set_members_history` holds at the entry's
`fct_entries.outbox_sequence`, once per set, scoped to the set's journal.
Two alternatives were rejected. Membership at the cutoff would leave out a
backdated posting made after an add (cala rolled it in) and keep one made
after a removal but dated before it (cala did not). Membership at the
entry's `recorded_at` would leave out every backdated posting of a member,
even at the end of the timeline. On the fixtures all three agree at every
cutoff, because cala's guard leaves nothing for them to disagree on;
`test_as_of_postings_roll_up_by_the_membership_they_were_posted_under`
builds the disagreement on a copy of the warehouse (the removed account
posting after it left, backdated into its old membership and before it
ever joined) and holds the tool to a replay of the outbox.

The membership history is placed on the outbox sequence because
`recorded_at` cannot place it: it is the operation clock at transaction
start, 3 of the 98 fixture membership changes are dated before the change
that precedes them, and a remove can in principle be dated before the add
it closes. The `recorded_at` of each interval's opening and closing change
is kept as `valid_from` / `valid_to`; where they are inverted the row is
valid at no instant on that axis and still exact on the sequence. None is
inverted in the fixtures.

## Quality KPIs

The controls above are zero-tolerance: a build is green or it is not. That
answers "is the ledger right now?" and nothing else. The quality layer keeps
the history, so the same tests also answer "how has it been going?", which
is the literal job of *suivre et améliorer les indicateurs de performance et
les processus de gestion de la qualité*.

Nothing new runs. Two hooks in `dbt/macros/quality.sql` make every dbt
invocation of this project record itself, on every target:

- `on-run-start` creates `quality.dbt_test_results`, `quality.model_row_counts`
  and `quality.source_freshness` if they are missing;
- `on-run-end` appends this invocation's rows: one per test result (status,
  rows returned, duration, which model it tested, whether it is one of the
  controls), one per model built with its `count(*)`, and for the two streams
  everything hangs off, `cala_entry_events` and the outbox, the newest
  `recorded_at`, the highest outbox sequence, and the lag from that to the
  run's start.

Who records is the var `cala_warehouse_record_quality`. Unset, the hooks
record only when this project is the one dbt runs (`project_name ==
'cala_warehouse'`). dbt also runs an installed package's hooks, and a project
that installs this one should not find a `quality` schema it never asked
for, holding its own tests. Such a project opts in with:

```yaml
# the consuming project's dbt_project.yml
vars:
  cala_warehouse_record_quality: true
```

`--vars '{cala_warehouse_record_quality: false}'` switches recording off
here as well. While it is off nothing is created: the `stg_quality_*` models
read empty, typed relations through `optional_source()` (as
`stg_cala_erasures` does for the erasure log), so the build stays green and
the KPI marts are empty.

Three marts, tagged `quality`, turn the rows into KPIs tracked over time:

| mart | grain | KPI |
|---|---|---|
| `fct_test_results` | (invocation, test) | pass rate history per test; `is_control` separates the nine controls from the schema tests |
| `fct_row_count_drift` | (invocation, model) | row count against the previous build of the same model; `is_outlier` past `var('row_count_drift_threshold_pct')` (20 by default) |
| `rpt_quality_kpis` | invocation | one row per run: `pass_rate`, `all_controls_passed`, `outbox_freshness_lag_s`, `entries_freshness_lag_s`, `max_abs_drift_pct`, `outlier_models` |

The hooks record after the run, so a run's own numbers reach the marts on
the next materialisation: `make quality` (`dbt run --select tag:quality`)
refreshes just those three marts without re-running the tests. The marts
report; they never gate. A failed control still fails the build on its own,
and now also leaves a `fail` row with dbt's "Got N results" message behind
it. The hooks never record a data value: no failing rows, and no error text,
because a database error quotes the value that broke it (an account name in
a failed cast, say) and the quality tables are outside every erasure.

`quality_kpis(last_n)` on the MCP server returns the last runs,
`latest_not_passed_tests` (every test the latest recorded run did not pass:
fail, error, warn or skipped, each with its status) and that run's drift
outliers, so "what broke last night, and was it the data or the build?" is
one call. Two
things to know when reading the numbers: the entries stream's freshness lag
is inflated by backdated entries (`recorded_at` is caller-supplied, see
"Extraction"), so the outbox lag is the ingestion-lag signal; and the seeds
never change, so on the CI path drift is 0 and freshness grows by one day a
day, which is exactly what a static fixture should show.

## Portability

`profiles.yml` has a `bigquery` target. Dialect differences live in
`dbt/macros/cross_db.sql` (`adapter.dispatch`), seeds are disabled off DuckDB
so fixtures never land on a real warehouse, and `sources.yml` names the
tables `cala-extract` lands (with `--destination bigquery`, the same names in
a BigQuery dataset). Untested against a live BigQuery project.

```sh
DBT_BIGQUERY_PROJECT=... DBT_BIGQUERY_DATASET=... TARGET=bigquery make run
```

## Regenerating the fixtures

```sh
make fixtures                 # needs Docker, psql, and cala at ../cala
make build FULL_REFRESH=1     # the incremental table must be rebuilt after seeds are replaced
```

`FULL_REFRESH=1` is also needed once on a warehouse built before the
`json_object` fix (a JSON `null` metadata used to land as the string `'null'`
in `stg_cala_entries`; it is now SQL NULL, and the incremental table keeps
its old rows until rebuilt).

`generate.sh` starts Postgres 18, runs `cargo test --workspace` for cala in a
`rust:1-bookworm` container (compile artefacts are cached in Docker volumes,
so the first run takes several minutes and later ones about one), dumps the
tables and writes `MANIFEST.md`. One cala test fails on a fresh database
(a migration bootstrap race in the first test to run); it writes no data and
is listed in the manifest rather than hidden.

## Out of scope, deliberately

No orchestrator (the extractor is one idempotent command), no logical
replication (the outbox gives change data capture without a replication
slot), no crypto-shredding: erasure here is targeted deletion, which is
verifiable in place; per-entity keys would only earn their complexity if a
retention rule required the value to survive the request for a while.

No auth on the MCP server either: it is a local stdio process over a local
file, which is the right shape for v1 and the wrong one for anything shared.

Ideas that follow from this one: an as-of on the outbox sequence instead
of `recorded_at`, which has neither the backdated nor the concurrent-posting
gap (see "Finding: as-of reconciliation and backdated entries"); the same
tools over BigQuery once the package has run there.

## Development

Built with Claude Code; see `CLAUDE.md` for the conventions that every model
and test follow, and the commit history for how it was put together.
