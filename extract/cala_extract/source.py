"""The dlt source: one consistent snapshot of cala's Postgres, with the outbox
as the change log.

Why the outbox and not `recorded_at`
------------------------------------
es-entity writes `recorded_at` as `COALESCE($caller_supplied, NOW())`: the
application may backdate it (cala's own tests post entries dated a year
earlier than the day they ran) and `NOW()` is transaction *start* time, so
commit order is not `recorded_at` order either. No column on the `*_events`
tables is monotonic, and a time cursor would silently miss rows.

The outbox's `sequence` is the one monotonic cursor in the schema: a
`BIGSERIAL` primary key, `CACHE 1`, and obix (cala's outbox library) keeps
the log gap-free by inserting `payload NULL` placeholder rows for sequences
whose transaction rolled back. Every write cala makes to an entity is
announced on it in the same transaction. So:

1. Read outbox rows with `sequence > watermark` in order.
2. From their payloads collect the entity ids each stream needs, and fetch
   those entities' `*_events` rows by key. Merge on `(id, sequence)`.
3. Advance the watermark only across a *contiguous* run of sequences. A
   missing sequence below the highest one seen is either an in-flight
   transaction (wait) or an abandoned one (skip); which of the two is
   decided the way obix decides it, see `resolve_watermark`.

Versioned tables
----------------
`cala_balance_history` is append-only too, but the outbox announces none of
its writes and its `recorded_at` is `NOW()`, transaction start time, so
neither can drive it. Its driver can: `cala_current_balances` holds each
(journal, account, currency)'s `latest_version`, written by the same
statement as the history row. The watermark is per key: the highest
version the warehouse already holds, read from the destination before the
snapshot (`pipeline.landed_versions`), so it follows the warehouse the way
the outbox watermark does. In the snapshot:

1. Compare the driver with the landed watermarks, sent as parallel arrays
   (the snapshot is READ ONLY: no temp table). A key whose `latest_version`
   is the landed version, with the same row id, needs nothing, and history
   is not read for it: a quiet run reads no history at all.
2. Fetch history for the rest, by key: every version of a key never
   landed; for a key that moved on, the versions from the landed one up.
   The landed version is the seam: it must still be the same row upstream
   (same `latest_entry_id`), and it is not loaded again.
3. A key the warehouse holds a later version of than the source, a key
   the source no longer has, or a seam that does not match, means the
   source was restored or rewritten under the warehouse. Nothing is loaded
   for that key, the run reports it (`RunState.diverged`) and `--verify`
   fails. `--full-refresh` realigns the warehouse with the source, once
   someone has decided that is the right thing to do. Without the seam a
   restore would go unnoticed as soon as the restored source wrote past
   the landed version again, and the warehouse would hold two timelines.

Nothing is ever in flight here: a version and the `latest_version` that
records it commit together, and versions of one key commit in order, so a
snapshot that shows version n shows 1..n. Merged on
`(journal_id, account_id, currency, version)`, so a replay is idempotent.

All reads happen in a single REPEATABLE READ, READ ONLY transaction, so the
streams, the versioned table and the replaced state tables describe the
same instant and the reconciliation controls hold after every run, not
only when cala is idle.
"""

from __future__ import annotations

import json
from dataclasses import dataclass, field
from typing import Any, Iterator

import dlt
import psycopg
from psycopg.rows import dict_row

from cala_extract.tables import (
    ALL_TABLES,
    OUTBOX,
    STATE,
    STREAMS,
    VERSIONED,
    Columns,
    Stream,
    Versioned,
    columns,
)

# A gap wider than this is not an obix-shaped gap (each rolled-back
# transaction burns exactly one sequence); stop enumerating and stall.
GAP_ENUMERATION_LIMIT = 10_000

# What the warehouse holds of a versioned table: key -> (highest version,
# that row's row_id). Key values are text, the way they are landed.
Landed = dict[tuple[str, ...], tuple[int, str | None]]

DIVERGED_REASONS = {
    "ahead": "the warehouse holds a later version than the source's latest",
    "missing": "the source no longer has the key",
    "rewritten": "the source's row at the landed version is not the landed row",
}


@dataclass
class Snapshot:
    """A REPEATABLE READ, READ ONLY transaction on the source.

    `marker` is an xid taken by a separate auto-commit statement right after
    the snapshot was established, the way obix's `abandonment_marker` does
    it. Xids are handed out in order, so every transaction that had begun
    writing before the snapshot holds a smaller xid than the marker, and the
    marker's own transaction is over immediately, so it never holds the
    horizon back itself. (The snapshot's xmax is not usable for this: it is
    "latest completed xid + 1", and a running transaction can sit at or
    above it.)
    """

    conn: psycopg.Connection
    marker: int
    _cursors: int = 0

    @classmethod
    def open(cls, url: str) -> "Snapshot":
        conn = psycopg.connect(url, autocommit=False, row_factory=dict_row)
        conn.isolation_level = psycopg.IsolationLevel.REPEATABLE_READ
        conn.read_only = True
        # The first statement establishes the snapshot. Then the marker, on
        # its own connection so its transaction ends at once.
        conn.execute("select pg_current_snapshot()")
        with psycopg.connect(url, autocommit=True) as marker_conn:
            marker = marker_conn.execute("select pg_current_xact_id()::text").fetchone()[0]
        return cls(conn=conn, marker=int(marker))

    def close(self) -> None:
        try:
            self.conn.rollback()
        finally:
            self.conn.close()

    def count(self, table: str) -> int:
        return self.conn.execute(f"select count(*) as n from {table}").fetchone()["n"]

    def pages(self, sql: str, params: list[Any], page_size: int) -> Iterator[list[dict[str, Any]]]:
        """Stream a query through a server-side cursor, one page at a time."""
        self._cursors += 1
        with self.conn.cursor(name=f"cala_extract_{self._cursors}") as cur:
            cur.itersize = page_size
            cur.execute(sql, params)
            while rows := cur.fetchmany(page_size):
                yield rows


@dataclass
class RunState:
    """What one run learned; filled in during extraction, reported after."""

    watermark_before: int = 0
    watermark_after: int = 0
    highest_seen: int = 0
    # The sequence the watermark stopped short of, if it could not advance
    # to `highest_seen`: an in-flight transaction, or a late commit that the
    # next run will load.
    stalled_at: int | None = None
    # Sequences proven abandoned and skipped over.
    abandoned: list[int] = field(default_factory=list)
    # outbox page (keyed by its first sequence) -> stream table -> entity ids
    touched: dict[int, dict[str, set[str]]] = field(default_factory=dict)
    source_counts: dict[str, int] = field(default_factory=dict)
    # versioned table -> the keys whose landed rows the source no longer
    # agrees with: {key columns..., landed_version, source_version, reason},
    # reason one of DIVERGED_REASONS. Nothing was loaded for them.
    diverged: dict[str, list[dict[str, Any]]] = field(default_factory=dict)


def resolve_watermark(
    source_url: str, marker: int, highest_seen: int, missing: list[int]
) -> tuple[int, int | None, list[int]]:
    """Decide how far the watermark may advance given the sequences that were
    missing below `highest_seen` in the snapshot.

    Returns (new_watermark, stalled_at, abandoned).

    The argument is obix's own (`abandonment_proof_passed`): every sequence
    below one that was visible in the snapshot was allocated before the
    snapshot, by a transaction with `xid < marker`. Once the xmin horizon has
    passed the marker (`pg_snapshot_xmin(pg_current_snapshot()) > marker` in
    a fresh transaction), every such transaction has ended. A sequence that
    is *still* absent then was never committed: it is abandoned and safe to
    skip. One that appeared meanwhile was a late commit; the watermark stops
    before it so the next run loads it. If the horizon has not passed, a
    writer may still own the gap and the watermark stops at the first hole.
    """
    if not missing:
        return highest_seen, None, []
    first = missing[0]
    with psycopg.connect(source_url, autocommit=True) as conn:
        passed = conn.execute(
            "select pg_snapshot_xmin(pg_current_snapshot()) > %s::text::xid8 as passed",
            [str(marker)],
        ).fetchone()[0]
        if not passed:
            return first - 1, first, []
        present = {
            r[0]
            for r in conn.execute(
                f"select sequence from {OUTBOX} where sequence = any(%s::bigint[])", [missing]
            ).fetchall()
        }
    abandoned: list[int] = []
    for seq in missing:
        if seq in present:
            return seq - 1, seq, abandoned
        abandoned.append(seq)
    return highest_seen, None, abandoned


def _diverged(v: Versioned, key: tuple[str, ...], landed: int, source: int | None, reason: str) -> dict[str, Any]:
    return {**dict(zip(v.key, key)), "landed_version": landed, "source_version": source, "reason": reason}


def versioned_rows(
    snapshot: Snapshot,
    run: RunState,
    v: Versioned,
    cols: Columns,
    landed: Landed | None,
    page_size: int,
) -> Iterator[list[dict[str, Any]]]:
    """The rows of a versioned table the warehouse does not hold yet (see
    "Versioned tables" above). With nothing landed, one scan."""
    diverged = run.diverged.setdefault(v.table, [])
    order = ", ".join(f'h."{c}"' for c in v.primary_key)
    if not landed:
        yield from snapshot.pages(f"select {cols.select_list} from {v.table} as h order by {order}", [], page_size)
        return

    # 1. the driver against the landed watermarks: only keys that differ come back
    key_arrays = ", ".join(f"%s::{cols.pg_types[c]}[]" for c in v.key)
    compare = f"""
        with landed as (
            select *
            from unnest({key_arrays}, %s::int8[], %s::text[])
                as l({", ".join(f"l_{c}" for c in v.key)}, l_version, l_row_id)
        )
        select
            {", ".join(f'coalesce(d."{c}", l.l_{c})::text as "{c}"' for c in v.key)},
            l.l_version as landed_version,
            l.l_row_id as landed_row_id,
            d."{v.driver_version}" as source_version
        from {v.driver} as d
        full outer join landed as l
            on {" and ".join(f'l.l_{c} = d."{c}"' for c in v.key)}
        where l.l_version is distinct from d."{v.driver_version}"
           or ({v.driver_row_id})::text is distinct from l.l_row_id
    """
    keys = list(landed)
    params: list[Any] = [[k[i] for k in keys] for i in range(len(v.key))]
    params += [[landed[k][0] for k in keys], [landed[k][1] for k in keys]]

    fresh: list[tuple[str, ...]] = []
    # key -> (landed version, landed row id, source version), for keys the source moved on from
    seams: dict[tuple[str, ...], tuple[int, str | None, int]] = {}
    for page in snapshot.pages(compare, params, page_size):
        for r in page:
            key = tuple(r[c] for c in v.key)
            landed_version, source_version = r["landed_version"], r["source_version"]
            if landed_version is None:
                fresh.append(key)
            elif source_version is None:
                diverged.append(_diverged(v, key, landed_version, None, "missing"))
            elif source_version <= landed_version:
                reason = "ahead" if source_version < landed_version else "rewritten"
                diverged.append(_diverged(v, key, landed_version, source_version, reason))
            else:
                seams[key] = (landed_version, r["landed_row_id"], source_version)
    if not fresh and not seams:
        return

    # 2. history by key: all of a fresh key, a moved-on key from its seam up
    wanted = [(k, 1) for k in fresh] + [(k, seam[0]) for k, seam in seams.items()]
    fetch = f"""
        with wanted as (
            select *
            from unnest({key_arrays}, %s::int8[])
                as w({", ".join(f"w_{c}" for c in v.key)}, w_from_version)
        )
        select {cols.select_list}
        from {v.table} as h
        inner join wanted as w
            on {" and ".join(f'w.w_{c} = h."{c}"' for c in v.key)}
           and h."{v.version}" >= w.w_from_version
        order by {order}
    """
    params = [[k[i] for k, _ in wanted] for i in range(len(v.key))] + [[n for _, n in wanted]]
    # 3. seam key -> whether its first row is the landed row, at the landed version
    checked: dict[tuple[str, ...], bool] = {}
    for page in snapshot.pages(fetch, params, page_size):
        rows: list[dict[str, Any]] = []
        for row in page:
            key = tuple(row[c] for c in v.key)
            seam = seams.get(key)
            if seam is None:
                rows.append(row)
                continue
            if key not in checked:
                checked[key] = row[v.version] == seam[0] and row[v.row_id] == seam[1]
                if not checked[key]:
                    diverged.append(_diverged(v, key, seam[0], seam[2], "rewritten"))
            if checked[key] and row[v.version] > seam[0]:
                rows.append(row)
        if rows:
            yield rows
    for key in seams.keys() - checked.keys():
        # the driver moved on, but history holds nothing at or above the landed version
        seam = seams[key]
        diverged.append(_diverged(v, key, seam[0], seam[2], "rewritten"))


@dlt.source(name="cala", max_table_nesting=0)
def cala_source(
    snapshot: Snapshot,
    run: RunState,
    *,
    source_url: str,
    watermark: int,
    landed: dict[str, Landed | None] | None = None,
    page_size: int = 5000,
    verify: bool = False,
):
    conn = snapshot.conn
    if verify:
        run.source_counts = {t: snapshot.count(t) for t in ALL_TABLES}

    outbox_cols = columns(conn, OUTBOX)
    stream_cols = {s.table: columns(conn, s.table) for s in STREAMS}

    @dlt.resource(
        name=OUTBOX,
        write_disposition="merge",
        primary_key="sequence",
        columns=outbox_cols.hints,
    )
    def outbox() -> Iterator[list[dict[str, Any]]]:
        state = dlt.current.resource_state()
        run.watermark_before = watermark
        expected = watermark + 1
        highest = watermark
        missing: list[int] = []
        sql = f"select {outbox_cols.select_list} from {OUTBOX} where sequence > %s order by sequence"
        for page in snapshot.pages(sql, [watermark], page_size):
            touched: dict[str, set[str]] = {s.table: set() for s in STREAMS}
            for row in page:
                seq = int(row["sequence"])
                if seq > expected and len(missing) < GAP_ENUMERATION_LIMIT:
                    missing.extend(range(expected, min(seq, expected + GAP_ENUMERATION_LIMIT - len(missing))))
                expected = seq + 1
                highest = seq
                payload = json.loads(row["payload"]) if row["payload"] else None
                for stream in STREAMS:
                    entity_id = stream.ids_in(payload)
                    if entity_id:
                        touched[stream.table].add(entity_id)
            run.touched[int(page[0]["sequence"])] = touched
            yield page

        run.highest_seen = highest
        run.watermark_after, run.stalled_at, run.abandoned = resolve_watermark(
            source_url, snapshot.marker, highest, missing
        )
        state["watermark"] = run.watermark_after
        state["highest_seen"] = highest

    def scan(table: str, cols: Columns, order_by: str) -> Iterator[list[dict[str, Any]]]:
        yield from snapshot.pages(
            f"select {cols.select_list} from {table} order by {order_by}", [], page_size
        )

    def keyed(stream: Stream, cols: Columns):
        seen: set[str] = set()

        @dlt.transformer(
            data_from=outbox,
            name=stream.table,
            write_disposition="merge",
            primary_key=("id", "sequence"),
            columns=cols.hints,
        )
        def events(page: list[dict[str, Any]]) -> Iterator[list[dict[str, Any]]]:
            ids = run.touched.get(int(page[0]["sequence"]), {}).get(stream.table, set()) - seen
            if not ids:
                return
            seen.update(ids)
            yield from snapshot.pages(
                f"select {cols.select_list} from {stream.table} "
                f"where id = any(%s::uuid[]) order by id, sequence",
                [sorted(ids)],
                page_size,
            )

        return events

    resources: list[Any] = [outbox]
    for stream in STREAMS:
        cols = stream_cols[stream.table]
        if watermark == 0:
            # First load: one sequential scan beats a keyed fetch per page.
            resources.append(
                dlt.resource(
                    scan(stream.table, cols, "id, sequence"),
                    name=stream.table,
                    write_disposition="merge",
                    primary_key=("id", "sequence"),
                    columns=cols.hints,
                )
            )
        else:
            resources.append(keyed(stream, cols))

    for table in STATE:
        cols = columns(conn, table)
        resources.append(
            dlt.resource(
                scan(table, cols, "1"),
                name=table,
                write_disposition="replace",
                columns=cols.hints,
            )
        )

    for v in VERSIONED:
        cols = columns(conn, v.table)
        resources.append(
            dlt.resource(
                versioned_rows(snapshot, run, v, cols, (landed or {}).get(v.table), page_size),
                name=v.table,
                write_disposition="merge",
                primary_key=v.primary_key,
                columns=cols.hints,
            )
        )
    return resources


__all__ = [
    "DIVERGED_REASONS", "Landed", "Snapshot", "RunState", "cala_source", "resolve_watermark",
    "versioned_rows", "STATE", "STREAMS", "VERSIONED", "OUTBOX",
]
