"""What the extractor lands, and how each table is loaded.

Three load paths, one per shape in cala's schema:

* **streams** (`cala_<entity>_events`): append-only, `UNIQUE(id, sequence)`.
  Loaded incrementally, driven by the outbox (see source.py), and merged on
  `(id, sequence)` so replaying is idempotent.
* **versioned** (`cala_balance_history`): append-only, numbered versions
  per key, with a state table (the *driver*) that holds each key's latest
  version and is written in the same statement. The outbox announces none
  of these writes, so it cannot drive them; the driver can. Loaded by
  version: the watermark is, per key, the highest version the warehouse
  already holds, and a run fetches only the versions above it. Merged on
  `(key, version)`.
* **state** (everything else): mutable current-state tables and cala's own
  balance projection. Replaced whole every run. A sequence watermark is
  wrong for these, so `replace` is the correct disposition, not a lazy one.

The outbox itself is a stream keyed on its global `sequence`.

A table qualifies as versioned only when all of these hold upstream: it is
insert-only (no UPDATE, no DELETE), a version is written in the same
transaction as the driver row that records it as latest, a key's versions
are written in order (so a snapshot that sees version n sees 1..n), and a
column identifies the row at a version (`row_id`) and the driver carries
the same value for its latest version (`driver_row_id`), so a source that
was restored or rewritten under the warehouse is detected, not merged over.
`cala_balance_history` meets all four in cala's code (`posting/repo.rs`,
`balance/repo.rs`: one `INSERT ... RETURNING` into history feeds the upsert
of `cala_current_balances` in the same statement, and writers of one
(journal, account, currency) are serialised by an advisory lock held to
commit), and on the seeds: every key holds versions 1..latest_version.

Column lists are not hard-coded: `columns()` reads information_schema at run
time and applies one cast per type family, so a new column upstream lands
without a code change and the landed shapes match the committed seeds
(UUIDs and JSON as text, enums as text, timestamps as naive UTC).
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any

import psycopg
from psycopg.rows import tuple_row

OUTBOX = "cala_persistent_outbox_events"


@dataclass(frozen=True)
class Stream:
    """An event stream and the outbox payloads that announce writes to it.

    `id_paths` maps an outbox payload `type` to the key path of the entity id
    inside that payload. An account set's backing account has no
    `account_created` of its own, so the account stream also listens to the
    `account_set_*` payloads (the set id *is* the backing account id).
    """

    table: str
    id_paths: dict[str, tuple[str, ...]]

    def ids_in(self, payload: dict[str, Any] | None) -> str | None:
        if not payload:
            return None
        path = self.id_paths.get(payload.get("type", ""))
        if path is None:
            return None
        node: Any = payload
        for key in path:
            node = node.get(key) if isinstance(node, dict) else None
        return node if isinstance(node, str) else None


STREAMS: tuple[Stream, ...] = (
    Stream(
        "cala_journal_events",
        {"journal_created": ("journal", "id"), "journal_updated": ("journal", "id")},
    ),
    Stream(
        "cala_account_events",
        {
            "account_created": ("account", "id"),
            "account_updated": ("account", "id"),
            "account_set_created": ("account_set", "id"),
            "account_set_updated": ("account_set", "id"),
        },
    ),
    Stream(
        "cala_account_set_events",
        {
            "account_set_created": ("account_set", "id"),
            "account_set_updated": ("account_set", "id"),
        },
    ),
    Stream(
        "cala_transaction_events",
        {
            "transaction_created": ("transaction", "id"),
            "transaction_updated": ("transaction", "id"),
        },
    ),
    Stream("cala_entry_events", {"entry_created": ("entry", "id")}),
)

# Replaced every run. cala_tx_template_events is append-only but is loaded
# here on purpose: templates are immutable (the entity has one event variant)
# and tiny, and the fixtures contain a template with two `initialized` events
# and a single outbox row, so the outbox is not a complete change signal for
# it. Replacing 50 rows costs nothing; missing one would.
STATE: tuple[str, ...] = (
    "cala_journals",
    "cala_accounts",
    "cala_account_sets",
    "cala_account_set_member_accounts",
    "cala_account_set_member_account_sets",
    "cala_tx_templates",
    "cala_tx_template_events",
    "cala_transactions",
    "cala_entries",
    "cala_current_balances",
)


@dataclass(frozen=True)
class Versioned:
    """An append-only table of numbered versions per key, and the state table
    (`driver`) that holds each key's latest version.

    `key` + `version` is the table's unique key. `driver_version` is the
    driver's column for the latest version written. `row_id` is the column
    that tells one row at a version from another, and `driver_row_id` the
    Postgres expression on the driver row that yields the same value for
    the latest version: together they are the seam check, the proof that
    the row the warehouse holds at its watermark is still the source's row
    at that version (see source.py, "Versioned tables").
    """

    table: str
    key: tuple[str, ...]
    version: str
    driver: str
    driver_version: str
    row_id: str
    driver_row_id: str

    @property
    def primary_key(self) -> tuple[str, ...]:
        return (*self.key, self.version)


VERSIONED: tuple[Versioned, ...] = (
    # cala writes `values` from the same BalanceSnapshot that fills
    # latest_entry_id, so latest_values->>'entry_id' is the latest row's id.
    Versioned(
        table="cala_balance_history",
        key=("journal_id", "account_id", "currency"),
        version="version",
        driver="cala_current_balances",
        driver_version="latest_version",
        row_id="latest_entry_id",
        driver_row_id="latest_values ->> 'entry_id'",
    ),
)

ALL_TABLES: tuple[str, ...] = (OUTBOX, *(s.table for s in STREAMS), *STATE, *(v.table for v in VERSIONED))


@dataclass(frozen=True)
class Columns:
    """The select list for one table and the dlt column hints that pin the
    landed types (every column is declared, so an all-NULL column such as
    `context` still gets created)."""

    names: tuple[str, ...]
    select_list: str
    hints: dict[str, dict[str, Any]]
    # column -> its Postgres type name (`udt_name`: uuid, varchar, int4, ...),
    # for casting array parameters that are compared with the column
    pg_types: dict[str, str]


def columns(conn: psycopg.Connection, table: str) -> Columns:
    with conn.cursor(row_factory=tuple_row) as cur:
        rows = cur.execute(
            """
            select column_name, data_type, udt_name
            from information_schema.columns
            where table_schema = current_schema() and table_name = %s
            order by ordinal_position
            """,
            [table],
        ).fetchall()
    if not rows:
        raise LookupError(f"table {table!r} not found in the source database")

    exprs: list[str] = []
    hints: dict[str, dict[str, Any]] = {}
    for name, data_type, _ in rows:
        quoted = f'"{name}"'
        if data_type == "timestamp with time zone":
            exprs.append(f"({quoted} at time zone 'utc') as {quoted}")
            hints[name] = {"data_type": "timestamp", "timezone": False, "precision": 6}
        elif data_type == "timestamp without time zone":
            exprs.append(quoted)
            hints[name] = {"data_type": "timestamp", "timezone": False, "precision": 6}
        elif data_type in ("uuid", "jsonb", "json", "USER-DEFINED"):
            # UUIDs for portability (BigQuery has none); JSON as text so
            # staging parses it through the cross-db macros; enums as text.
            exprs.append(f"{quoted}::text as {quoted}")
            hints[name] = {"data_type": "text"}
        elif data_type in ("character varying", "text", "character"):
            exprs.append(quoted)
            hints[name] = {"data_type": "text"}
        elif data_type in ("integer", "bigint", "smallint"):
            exprs.append(quoted)
            hints[name] = {"data_type": "bigint"}
        elif data_type == "boolean":
            exprs.append(quoted)
            hints[name] = {"data_type": "bool"}
        elif data_type == "date":
            exprs.append(quoted)
            hints[name] = {"data_type": "date"}
        elif data_type == "numeric":
            exprs.append(quoted)
            hints[name] = {"data_type": "decimal", "precision": 38, "scale": 18}
        else:
            raise TypeError(f"{table}.{name}: no cast rule for Postgres type {data_type!r}")
        hints[name]["name"] = name
    return Columns(tuple(r[0] for r in rows), ", ".join(exprs), hints, {r[0]: r[2] for r in rows})
