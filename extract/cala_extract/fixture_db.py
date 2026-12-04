"""Turn a Postgres database into "cala after its test suite ran".

Applies fixtures/schema.sql (cala's real DDL, dumped by fixtures/schema.sh)
and COPYs the committed seeds in. That gives the extractor and its tests a
source with cala's exact column types, constraints and partitioned outbox,
without needing cala or Docker at test time.

    python -m cala_extract.fixture_db postgres://user:password@localhost/pg

DESTRUCTIVE: drops and recreates the `public` schema of that database.
`withhold_outbox_after` keeps back everything the outbox announced after a
sequence, so a test can replay "cala kept running" with `Loaded.release()`.
That includes the balances: every `cala_balance_history` version written by
an entry announced after the cutoff is held back, and each
`cala_current_balances` row is rolled back to the last version kept (or
held back whole), which is what cala held at that sequence because it
writes the entry, its balance versions and the latest balance together.
"""

from __future__ import annotations

import csv
import io
import json
import sys
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Iterable

import psycopg

from cala_extract.paths import REPO_ROOT
from cala_extract.tables import OUTBOX, STREAMS, VERSIONED

SEED_DIR = REPO_ROOT / "fixtures" / "seed"

BALANCE_HISTORY = VERSIONED[0]
ENTRY_STREAM = next(s for s in STREAMS if s.table == "cala_entry_events")

# Withheld rows of these tables are upserts on release, not inserts: a
# balance that already existed at the cutoff is updated in place, as in cala.
UPSERT_ON: dict[str, tuple[str, ...]] = {BALANCE_HISTORY.driver: BALANCE_HISTORY.key}
SCHEMA_SQL = REPO_ROOT / "fixtures" / "schema.sql"

# COPY order respects the foreign keys in schema.sql.
LOAD_ORDER: tuple[str, ...] = (
    "cala_journals",
    "cala_accounts",
    "cala_account_sets",
    "cala_account_set_member_accounts",
    "cala_account_set_member_account_sets",
    "cala_tx_templates",
    "cala_transactions",
    "cala_entries",
    "cala_current_balances",
    "cala_balance_history",
    "cala_journal_events",
    "cala_account_events",
    "cala_account_set_events",
    "cala_tx_template_events",
    "cala_transaction_events",
    "cala_entry_events",
    OUTBOX,
)

# Columns the seeds carry that Postgres computes itself.
GENERATED: dict[str, tuple[str, ...]] = {"cala_entries": ("account_is_account_set",)}

STREAM_TABLES = {OUTBOX, *(s.table for s in STREAMS)}


@dataclass
class Loaded:
    url: str
    row_counts: dict[str, int] = field(default_factory=dict)
    # rows kept back per table, as (header, rows), written by release()
    withheld: dict[str, tuple[list[str], list[list[str]]]] = field(default_factory=dict)
    outbox_max_sequence: int = 0

    def withheld_counts(self) -> dict[str, int]:
        return {t: len(rows) for t, (_, rows) in self.withheld.items() if rows}

    def release(self) -> None:
        """Write every withheld row, in load order and in one transaction, the
        way cala would have written them: "cala kept running"."""
        with psycopg.connect(self.url) as conn:
            for table in LOAD_ORDER:
                header, rows = self.withheld.get(table, ([], []))
                if not rows:
                    continue
                if table in UPSERT_ON:
                    _upsert_csv(conn, table, header, rows, UPSERT_ON[table])
                else:
                    _copy_csv(conn, table, header, rows)
            conn.commit()


def read_seed(table: str) -> tuple[list[str], list[list[str]]]:
    with (SEED_DIR / f"{table}.csv").open(newline="") as fh:
        reader = csv.reader(fh)
        header = next(reader)
        return header, list(reader)


def _copy_csv(conn: psycopg.Connection, table: str, header: list[str], rows: Iterable[list[str]]) -> int:
    """COPY rows in CSV format. An empty field is NULL, which is exactly how
    psql's \\copy wrote the seeds; only the state tables carry empty strings
    ("" names on backing accounts), and those are streamed raw by the caller."""
    buf = io.StringIO()
    writer = csv.writer(buf, lineterminator="\n")
    n = 0
    for row in rows:
        writer.writerow(row)
        n += 1
    cols = ", ".join(f'"{c}"' for c in header)
    with conn.cursor() as cur, cur.copy(f"COPY {table} ({cols}) FROM STDIN WITH (FORMAT csv)") as copy:
        copy.write(buf.getvalue())
    return n


def _copy_raw(conn: psycopg.Connection, table: str) -> int:
    path = SEED_DIR / f"{table}.csv"
    with path.open("rb") as fh:
        header = fh.readline().decode().strip().split(",")
        cols = ", ".join(f'"{c}"' for c in header)
        with conn.cursor() as cur, cur.copy(
            f"COPY {table} ({cols}) FROM STDIN WITH (FORMAT csv)"
        ) as copy:
            while chunk := fh.read(1 << 20):
                copy.write(chunk)
    return conn.execute(f"select count(*) from {table}").fetchone()[0]


def _upsert_csv(
    conn: psycopg.Connection, table: str, header: list[str], rows: list[list[str]], key: tuple[str, ...]
) -> None:
    """Insert rows, or overwrite every other column where `key` already exists."""
    conn.execute(f"create temp table _upsert (like {table} including defaults)")
    _copy_csv(conn, "_upsert", header, rows)
    cols = ", ".join(f'"{c}"' for c in header)
    updates = ", ".join(f'"{c}" = excluded."{c}"' for c in header if c not in key)
    conn.execute(
        f"insert into {table} ({cols}) select {cols} from _upsert "
        f"on conflict ({', '.join(key)}) do update set {updates}"
    )
    conn.execute("drop table _upsert")


def insert_rows(url: str, table: str, header: list[str], rows: list[list[str]]) -> None:
    """Append seed rows later (the "cala kept running" half of a test)."""
    with psycopg.connect(url) as conn:
        _copy_csv(conn, table, header, rows)
        conn.commit()


def entries_announced_after(outbox_rows: list[list[str]], header: list[str], cutoff: int) -> set[str]:
    """Ids of the entries whose `entry_created` sits after the cutoff."""
    seq_i, payload_i = header.index("sequence"), header.index("payload")
    return {
        entry_id
        for row in outbox_rows
        if int(row[seq_i]) > cutoff
        and (entry_id := ENTRY_STREAM.ids_in(json.loads(row[payload_i]) if row[payload_i] else None))
    }


def split_balances(late_entries: set[str]) -> dict[str, tuple[list[str], list[list[str]], list[list[str]]]]:
    """cala's balances as they stood before `late_entries` were posted, as
    table -> (header, rows to load now, rows to release later).

    A history version is late when the entry that wrote it (`latest_entry_id`)
    is. A current balance whose key has a late version is released later as
    the seed row; until then it is the last version kept (`latest_version`,
    `latest_values` from that history row), or absent when every version of
    the key is late. Raises if the late versions of a key are not its newest
    ones: that would be a state cala could never have been in."""
    v = BALANCE_HISTORY
    h_header, h_rows = read_seed(v.table)
    c_header, c_rows = read_seed(v.driver)
    h_key = [h_header.index(c) for c in v.key]
    h_version, h_row_id, h_values = h_header.index(v.version), h_header.index(v.row_id), h_header.index("values")

    keep_h: list[list[str]] = []
    hold_h: list[list[str]] = []
    last_kept: dict[tuple[str, ...], list[str]] = {}
    first_late: dict[tuple[str, ...], int] = {}
    for row in h_rows:
        key, version = tuple(row[i] for i in h_key), int(row[h_version])
        if row[h_row_id] in late_entries:
            hold_h.append(row)
            first_late[key] = min(version, first_late.get(key, version))
        else:
            keep_h.append(row)
            if key not in last_kept or version > int(last_kept[key][h_version]):
                last_kept[key] = row
    for key, version in first_late.items():
        if key in last_kept and int(last_kept[key][h_version]) > version:
            raise ValueError(f"{v.table} {key}: version {version} is late but a later one is not")

    c_key = [c_header.index(c) for c in v.key]
    c_version, c_values = c_header.index(v.driver_version), c_header.index("latest_values")
    keep_c: list[list[str]] = []
    hold_c: list[list[str]] = []
    for row in c_rows:
        key = tuple(row[i] for i in c_key)
        if key not in first_late:
            keep_c.append(row)
            continue
        hold_c.append(row)
        if key in last_kept:
            rolled_back = list(row)
            rolled_back[c_version] = last_kept[key][h_version]
            rolled_back[c_values] = last_kept[key][h_values]
            keep_c.append(rolled_back)
    return {v.driver: (c_header, keep_c, hold_c), v.table: (h_header, keep_h, hold_h)}


def mentions_up_to(outbox_rows: list[list[str]], header: list[str], cutoff: int) -> dict[str, dict[str, int]]:
    """For each stream: entity id -> how many outbox rows with sequence <= cutoff
    announce it. That is how many of the entity's events existed by then."""
    seq_i, payload_i = header.index("sequence"), header.index("payload")
    counts: dict[str, dict[str, int]] = {s.table: {} for s in STREAMS}
    for row in outbox_rows:
        if int(row[seq_i]) > cutoff:
            continue
        payload = json.loads(row[payload_i]) if row[payload_i] else None
        for stream in STREAMS:
            entity_id = stream.ids_in(payload)
            if entity_id:
                counts[stream.table][entity_id] = counts[stream.table].get(entity_id, 0) + 1
    return counts


def load_fixtures(url: str, *, withhold_outbox_after: int | None = None) -> Loaded:
    loaded = Loaded(url=url)
    outbox_header, outbox_rows = read_seed(OUTBOX)
    loaded.outbox_max_sequence = max(int(r[outbox_header.index("sequence")]) for r in outbox_rows)
    mentions = None
    balances: dict[str, tuple[list[str], list[list[str]], list[list[str]]]] = {}
    if withhold_outbox_after is not None:
        mentions = mentions_up_to(outbox_rows, outbox_header, withhold_outbox_after)
        balances = split_balances(entries_announced_after(outbox_rows, outbox_header, withhold_outbox_after))

    with psycopg.connect(url) as conn:
        conn.execute("drop schema public cascade")
        conn.execute("create schema public")
        conn.execute(SCHEMA_SQL.read_text())
        for table in LOAD_ORDER:
            if table in balances:
                header, keep, hold = balances[table]
                loaded.row_counts[table] = _copy_csv(conn, table, header, keep)
                loaded.withheld[table] = (header, hold)
                continue
            if table not in STREAM_TABLES and table not in GENERATED:
                loaded.row_counts[table] = _copy_raw(conn, table)
                continue
            header, rows = read_seed(table)
            if table in GENERATED:
                drop = [header.index(c) for c in GENERATED[table]]
                header = [c for i, c in enumerate(header) if i not in drop]
                rows = [[v for i, v in enumerate(r) if i not in drop] for r in rows]
            keep, hold = rows, []
            if mentions is not None and table == OUTBOX:
                seq_i = header.index("sequence")
                keep = [r for r in rows if int(r[seq_i]) <= withhold_outbox_after]
                hold = [r for r in rows if int(r[seq_i]) > withhold_outbox_after]
            elif mentions is not None and table in mentions:
                id_i, seq_i = header.index("id"), header.index("sequence")
                known = mentions[table]
                keep = [r for r in rows if int(r[seq_i]) <= known.get(r[id_i], 0)]
                hold = [r for r in rows if int(r[seq_i]) > known.get(r[id_i], 0)]
            loaded.row_counts[table] = _copy_csv(conn, table, header, keep)
            loaded.withheld[table] = (header, hold)
        conn.commit()
    return loaded


def main(argv: list[str] | None = None) -> int:
    args = sys.argv[1:] if argv is None else argv
    if len(args) != 1:
        print(__doc__, file=sys.stderr)
        return 2
    loaded = load_fixtures(args[0])
    for table, n in loaded.row_counts.items():
        print(f"{table:<42} {n:>8} rows")
    return 0


if __name__ == "__main__":
    sys.exit(main())
