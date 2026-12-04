"""cala_balance_history loaded by version against cala_current_balances.

The controls here: a run lands exactly the versions the warehouse does not
hold (new keys whole, moved-on keys from their landed version up, the seam
itself never again), a quiet run reads no history at all, and a source that
was restored or rewritten under the warehouse is reported and never merged
over. The first load, the second run that loads nothing, the half-then-half
load and the wiped warehouse are in test_extract.py with the streams.
"""

from __future__ import annotations

import json
import re
import uuid
from pathlib import Path

import duckdb
import psycopg

import cala_extract.pipeline as pipeline_module
import cala_extract.source as source_module
from cala_extract.cli import main as cli_main
from cala_extract.source import STATE, VERSIONED, Snapshot

from warehouse_checks import assert_raw_equals_seeds

V = VERSIONED[0]
HISTORY, BALANCES = V.table, V.driver
KEY = " and ".join(f"{c} = %s" for c in V.key)


def keys_with_versions(pg_url: str, n: int, at_least: int = 2) -> list[tuple[str, str, str]]:
    with psycopg.connect(pg_url) as conn:
        return [
            tuple(r)
            for r in conn.execute(
                f"select journal_id::text, account_id::text, currency from {BALANCES} "
                f"where latest_version >= %s order by 1, 2, 3 limit %s",
                [at_least, n],
            ).fetchall()
        ]


def latest_version(conn: psycopg.Connection, key: tuple[str, ...]) -> int:
    return conn.execute(f"select latest_version from {BALANCES} where {KEY}", list(key)).fetchone()[0]


def post_versions(conn: psycopg.Connection, key: tuple[str, str, str], n: int) -> list[str]:
    """What postings do to one balance: the next `n` history versions and the
    current balance recording the last, in the caller's transaction. A key
    without a balance gets its first. Returns the new versions' entry ids."""
    journal_id, account_id, currency = key
    row = conn.execute(f"select latest_version, latest_values::text from {BALANCES} where {KEY}", list(key)).fetchone()
    if row is None:
        template = conn.execute(f"select latest_values::text from {BALANCES} limit 1").fetchone()[0]
        row = (0, template)
    latest, values = row[0], json.loads(row[1])
    written = []
    for version in range(latest + 1, latest + n + 1):
        entry_id = str(uuid.uuid4())
        values = {**values, "journal_id": journal_id, "account_id": account_id, "currency": currency,
                  "version": version, "entry_id": entry_id}
        written.append((version, entry_id, json.dumps(values)))
    conn.execute(
        f"insert into {BALANCES} (journal_id, account_id, currency, latest_version, latest_values) "
        f"values (%s, %s, %s, %s, %s) on conflict (account_id, journal_id, currency) "
        f"do update set latest_version = excluded.latest_version, latest_values = excluded.latest_values",
        [journal_id, account_id, currency, written[-1][0], written[-1][2]],
    )
    for version, entry_id, doc in written:
        conn.execute(
            f"insert into {HISTORY} (journal_id, account_id, latest_entry_id, currency, version, values) "
            f"values (%s, %s, %s, %s, %s, %s)",
            [journal_id, account_id, entry_id, currency, version, doc],
        )
    return [e for _, e, _ in written]


def rewrite_version(conn: psycopg.Connection, key: tuple[str, ...], version: int) -> str:
    """A different row at a version cala already wrote (a restore, then other
    postings): a new entry id, in history and, if latest, in the balance."""
    entry_id = str(uuid.uuid4())
    conn.execute(f"update {HISTORY} set latest_entry_id = %s where {KEY} and version = %s", [entry_id, *key, version])
    conn.execute(
        f"update {BALANCES} set latest_values = jsonb_set(latest_values, '{{entry_id}}', to_jsonb(%s::text)) "
        f"where {KEY} and latest_version = %s",
        [entry_id, *key, version],
    )
    return entry_id


def landed(path: Path, key: tuple[str, ...]) -> list[tuple[int, str, str]]:
    """(version, latest_entry_id, _dlt_load_id) of one key in the warehouse."""
    conn = duckdb.connect(str(path), read_only=True)
    try:
        return conn.execute(
            f"select version, latest_entry_id, _dlt_load_id from raw.{HISTORY} where {KEY.replace('%s', '?')} order by version",
            list(key),
        ).fetchall()
    finally:
        conn.close()


def test_new_versions_and_new_keys_land_exactly(pg_url, full_fixtures, run, warehouse):
    """cala keeps posting: one balance moves on by two versions and an account
    gets its first balance in a new currency, three versions. The next run
    lands exactly those five rows; the version landed before (the seam) is
    compared, not loaded again; and the run after lands nothing."""
    run()
    path = warehouse["duckdb_path"]
    (moved,) = keys_with_versions(pg_url, 1)
    fresh = (moved[0], moved[1], "XTS")
    with psycopg.connect(pg_url) as conn:
        assert conn.execute(f"select count(*) from {BALANCES} where currency = 'XTS'").fetchone()[0] == 0
        was = latest_version(conn, moved)
        moved_entries = post_versions(conn, moved, 2)
        fresh_entries = post_versions(conn, fresh, 3)
        conn.commit()
    before = landed(path, moved)

    s = run(verify=True)
    assert s.rows_loaded[HISTORY] == 5
    assert s.diverged == {} and s.verification_failures == {}
    after = landed(path, moved)
    assert [r[0] for r in after] == list(range(1, was + 3))
    assert after[:was] == before  # same rows, same load ids: nothing below the watermark was rewritten
    assert [r[1] for r in after[was:]] == moved_entries
    assert len({r[2] for r in after[was:]} | {before[0][2]}) == 2
    assert [(r[0], r[1]) for r in landed(path, fresh)] == list(zip([1, 2, 3], fresh_entries))

    s = run(verify=True)
    assert s.rows_loaded[HISTORY] == 0 and s.verification_failures == {}


def test_a_quiet_run_reads_no_history(full_fixtures, run, monkeypatch):
    """Only the driver is compared with the landed watermarks; with nothing
    new, cala_balance_history is not queried at all."""
    executed: list[str] = []
    pages = Snapshot.pages

    def recording(self, sql, params, page_size):
        executed.append(sql)
        return pages(self, sql, params, page_size)

    monkeypatch.setattr(Snapshot, "pages", recording)
    reads_history = re.compile(rf"\bfrom\s+{HISTORY}\b")

    run()
    assert any(reads_history.search(q) for q in executed)  # the first load scans it
    executed.clear()
    s = run()
    assert s.rows_loaded[HISTORY] == 0
    assert any(f"from {BALANCES} as d" in q for q in executed)  # the comparison ran
    assert not any(reads_history.search(q) for q in executed)


def test_a_source_behind_the_warehouse_is_surfaced(pg_url, full_fixtures, run, warehouse, capsys):
    """The source no longer holds what the warehouse landed: a backup was
    restored, or history was rewritten. Each case is reported per key,
    nothing is loaded for those keys, --verify fails (the CLI exits 1) even
    where the row counts happen to agree, the healthy keys still load, and
    --full-refresh realigns the warehouse with the source."""
    run()
    path = warehouse["duckdb_path"]
    same, ahead, missing, overtaken, healthy = keys_with_versions(pg_url, 5)

    # 1. the row at the latest version is another row: counts still agree
    with psycopg.connect(pg_url) as conn:
        n_same = latest_version(conn, same)
        rewrite_version(conn, same, n_same)
        conn.commit()
    s = run(verify=True)
    assert s.diverged == {HISTORY: {"rewritten": 1}}
    assert s.diverged_keys[HISTORY] == [
        {**dict(zip(V.key, same)), "landed_version": n_same, "source_version": n_same, "reason": "rewritten"}
    ]
    assert s.verified[HISTORY] == (full_fixtures.row_counts[HISTORY],) * 2
    assert HISTORY in s.verification_failures
    assert s.rows_loaded[HISTORY] == 0

    # 2. a restore that lost a version, a key that is gone, a rewritten
    #    version the source has already written past, and a healthy posting
    with psycopg.connect(pg_url) as conn:
        n_ahead = latest_version(conn, ahead)
        conn.execute(f"delete from {HISTORY} where {KEY} and version = %s", [*ahead, n_ahead])
        conn.execute(
            f"update {BALANCES} c set latest_version = h.version, latest_values = h.values from {HISTORY} h "
            f"where h.journal_id = c.journal_id and h.account_id = c.account_id and h.currency = c.currency "
            f"and h.version = %s and c.journal_id = %s and c.account_id = %s and c.currency = %s",
            [n_ahead - 1, *ahead],
        )
        n_missing = latest_version(conn, missing)
        conn.execute(f"delete from {HISTORY} where {KEY}", list(missing))
        conn.execute(f"delete from {BALANCES} where {KEY}", list(missing))
        n_over = latest_version(conn, overtaken)
        rewrite_version(conn, overtaken, n_over)
        post_versions(conn, overtaken, 1)
        post_versions(conn, healthy, 1)
        conn.commit()
    kept = {k: landed(path, k) for k in (ahead, missing, overtaken)}

    common = ["--source-url", pg_url, "--duckdb-path", str(path), "--pipelines-dir", str(warehouse["pipelines_dir"])]
    capsys.readouterr()
    assert cli_main([*common, "--verify", "--json"]) == 1
    s = json.loads(capsys.readouterr().out)
    assert s["diverged"] == {HISTORY: {"rewritten": 2, "ahead": 1, "missing": 1}}
    reported = {tuple(k[c] for c in V.key): (k["landed_version"], k["source_version"], k["reason"]) for k in s["diverged_keys"][HISTORY]}
    assert reported == {
        same: (n_same, n_same, "rewritten"),
        ahead: (n_ahead, n_ahead - 1, "ahead"),
        missing: (n_missing, None, "missing"),
        overtaken: (n_over, n_over + 1, "rewritten"),
    }
    assert s["rows_loaded"][HISTORY] == 1  # the healthy key
    assert HISTORY in s["verification_failures"]
    assert {k: landed(path, k) for k in kept} == kept  # nothing loaded over them

    assert cli_main([*common, "--verify"]) == 1
    out = capsys.readouterr().out
    assert f"DIVERGED: {HISTORY}" in out and "ahead 1, missing 1, rewritten 2" in out

    with psycopg.connect(pg_url) as conn:
        source_rows = conn.execute(f"select count(*) from {HISTORY}").fetchone()[0]
    s = run(full_refresh=True, verify=True)
    assert s.diverged == {} and s.verification_failures == {}
    assert s.rows_loaded[HISTORY] == source_rows


def test_a_warehouse_that_replaced_history_continues_by_version(full_fixtures, run, warehouse, monkeypatch):
    """Before this load path, cala_balance_history was a state table replaced
    every run. A warehouse filled that way switches to merge in place: the
    next run lands nothing it already holds and still equals the seeds."""
    with monkeypatch.context() as m:
        m.setattr(source_module, "VERSIONED", ())
        m.setattr(source_module, "STATE", (*STATE, HISTORY))
        m.setattr(pipeline_module, "VERSIONED", ())
        s = run()
        assert s.rows_loaded[HISTORY] == full_fixtures.row_counts[HISTORY]

    s = run(verify=True)
    assert s.rows_loaded[HISTORY] == 0
    assert s.diverged == {} and s.verification_failures == {}
    assert_raw_equals_seeds(warehouse["duckdb_path"])
