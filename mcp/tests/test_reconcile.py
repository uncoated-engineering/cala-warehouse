import datetime as dt
import json
import shutil
from decimal import Decimal
from pathlib import Path

import duckdb
import pytest

from cala_mcp.manifest import Manifest
from cala_mcp.tools import reconcile


@pytest.fixture(scope="module")
def conn(duckdb_path):
    c = duckdb.connect(str(duckdb_path), read_only=True)
    yield c
    c.close()


def test_reconcile_is_green_on_the_committed_seeds(paths):
    r = reconcile(**paths)
    assert r["mismatches"] == []
    assert r["is_reconciled"] is True
    assert r["as_of"] is None
    names = [c["name"] for c in r["controls"]]
    assert names == ["assert_balances_reconcile", "assert_account_set_balances_reconcile"]
    leaf, sets = r["controls"]
    assert leaf["rows_by_status"].get("ok", 0) > 0 and leaf["mismatch_count"] == 0
    assert sets["rows_by_status"].get("ok", 0) > 0 and sets["mismatch_count"] == 0
    assert sum(leaf["rows_by_status"].values()) == leaf["rows_compared"]
    json.dumps(r)


def test_reconcile_agrees_with_the_dbt_tests(paths, conn):
    """The tool re-implements the two singular tests; both must give the same verdict."""
    m = Manifest.load(paths["manifest_path"])
    for name in ("assert_balances_reconcile", "assert_account_set_balances_reconcile"):
        node = m.test(name)
        compiled = node.get("compiled_code")
        if not compiled:
            pytest.skip(f"{name} has no compiled_code in the manifest; run `make build`")
        assert conn.sql(compiled).fetchall() == []
    assert reconcile(**paths)["mismatches"] == []


def test_reconcile_as_of_end_is_green(paths, conn):
    end = conn.sql(
        "select greatest((select max(recorded_at) from marts.fct_entries), "
        "(select max(recorded_at) from raw.cala_balance_history))"
    ).fetchone()[0]
    r = reconcile(as_of=end.isoformat(), **paths)
    assert r["as_of"] == end.isoformat()
    assert r["sources"]["cala"].startswith("cala_balance_history")
    assert r["mismatches"] == [] and r["is_reconciled"] is True
    now = reconcile(**paths)
    assert [c["rows_by_status"] for c in r["controls"]] == [c["rows_by_status"] for c in now["controls"]]
    assert r["sources"]["membership"].startswith("dim_account_set_members_history")
    assert now["sources"]["membership"] == "dim_account_set_members"
    assert any("membership is taken when each entry was posted" in c for c in r["caveats"])


def test_reconcile_as_of_before_cala_wrote_anything_reports_backdated_entries(paths, conn):
    """Entries whose recorded_at predates cala's first balance write are a real
    as-of gap: the warehouse has them, cala's history does not yet."""
    first_write = conn.sql("select min(recorded_at) from raw.cala_balance_history").fetchone()[0]
    cutoff = first_write.replace(microsecond=0) - dt.timedelta(seconds=1)
    backdated = conn.sql(
        "select count(*) from (select distinct journal_id, account_id, currency, layer "
        "from marts.fct_entries where recorded_at <= ?)",
        params=[cutoff],
    ).fetchone()[0]
    r = reconcile(as_of=cutoff.isoformat(), **paths)
    leaf = r["controls"][0]
    assert leaf["rows_compared"] == backdated
    assert leaf["rows_by_status"] == ({"missing_in_cala": backdated} if backdated else {})
    assert len(r["mismatches"]) == backdated
    assert all(m["control"] == "assert_balances_reconcile" and m["cala_dr_balance"] is None for m in r["mismatches"])
    assert r["is_reconciled"] is (backdated == 0)


def test_reconcile_limit_flags_truncation(paths, conn):
    first_write = conn.sql("select min(recorded_at) from raw.cala_balance_history").fetchone()[0]
    cutoff = first_write.replace(microsecond=0) - dt.timedelta(seconds=1)
    full = reconcile(as_of=cutoff.isoformat(), **paths)
    if not full["mismatches"]:
        pytest.skip("no backdated entries in these fixtures")
    r = reconcile(as_of=cutoff.isoformat(), limit=1, **paths)
    assert len(r["mismatches"]) == 1
    assert r["mismatches_truncated"] is True and r["is_reconciled"] is False
    assert r["controls"][0]["mismatch_count"] == full["controls"][0]["mismatch_count"]


def test_reconcile_rejects_bad_as_of(paths):
    with pytest.raises(ValueError, match="ISO-8601"):
        reconcile(as_of="last tuesday", **paths)


# ------------------------------------------------ as-of account-set membership
#
# cala rolls a posting into the sets its account belongs to when it is posted,
# and refuses to add or remove a member that has balance history in the set's
# journal (MemberHasBalanceHistory). reconcile(as_of) attributes each entry to
# the membership in place at its outbox sequence. The expectations below
# replay the outbox's membership changes in Python, not through the marts.

US = dt.timedelta(microseconds=1)


def _reaches(edges: set[tuple[str, str]], set_id: str, account_id: str) -> bool:
    """Is account_id underneath set_id, at any depth, over these direct edges?"""
    stack, seen = [set_id], set()
    while stack:
        node = stack.pop()
        if node in seen:
            continue
        seen.add(node)
        for parent, member in edges:
            if parent == node:
                if member == account_id:
                    return True
                stack.append(member)
    return False


def expected_set_balances(conn, set_id, cutoff):
    """By hand, for one set: {(currency, layer): (dr, cr)} over the entries in
    the set's journal recorded by the cutoff whose account was underneath the
    set when the entry was posted, replaying every membership change and
    entry in outbox order. Also returns the accounts that contributed."""
    journal_id = conn.sql(
        "select journal_id from marts.dim_account_sets where account_set_id = ?", params=[set_id]
    ).fetchone()[0]
    changes = conn.sql(
        "select outbox_sequence, account_set_id, member_id, membership_change "
        "from staging.stg_cala_account_set_members"
    ).fetchall()
    entries = conn.sql(
        "select outbox_sequence, account_id, currency, layer, debit_units, credit_units "
        "from marts.fct_entries where journal_id = ? and recorded_at <= ?",
        params=[journal_id, cutoff],
    ).fetchall()
    events = sorted(
        [(seq, ("change", s, m, change)) for seq, s, m, change in changes]
        + [(row[0], ("entry", *row[1:])) for row in entries]
    )
    edges: set[tuple[str, str]] = set()
    totals: dict[tuple[str, str], tuple[Decimal, Decimal]] = {}
    contributors: set[str] = set()
    for _, event in events:
        if event[0] == "change":
            _, s, m, change = event
            if change == "added":
                edges.add((s, m))
            else:
                edges.discard((s, m))
        else:
            _, account_id, currency, layer, dr, cr = event
            if _reaches(edges, set_id, account_id):
                contributors.add(account_id)
                old_dr, old_cr = totals.get((currency, layer), (Decimal(0), Decimal(0)))
                totals[(currency, layer)] = (old_dr + dr, old_cr + cr)
    return totals, contributors


def cala_set_balances(conn, set_id, cutoff):
    """cala's own figure for the set at the cutoff: per currency the latest
    history version written by then, unpivoted; 0/0 layers dropped."""
    rows = conn.sql(
        "select currency, values from raw.cala_balance_history "
        "where account_id = ? and recorded_at <= ? "
        "qualify row_number() over (partition by journal_id, currency order by version desc) = 1",
        params=[set_id, cutoff],
    ).fetchall()
    out = {}
    for currency, values in rows:
        for layer, amounts in json.loads(values).items():
            if not (isinstance(amounts, dict) and "dr_balance" in amounts):
                continue
            dr, cr = Decimal(amounts["dr_balance"]), Decimal(amounts["cr_balance"])
            if dr or cr:
                out[(currency, layer)] = (dr, cr)
    return out


def set_mismatches(result):
    return [m for m in result["mismatches"] if m["control"] == "assert_account_set_balances_reconcile"]


def test_as_of_rolls_a_member_in_from_its_first_posting_after_the_add(paths, conn):
    """One concrete nested set: an account joins it through a member set,
    then posts. As of before the add, and before its first posting, the
    account contributes nothing; from its posting on it does. At every
    cutoff the hand replay equals cala's balance history and reconcile
    reports no set mismatch."""
    picked = conn.sql(
        "select s.account_set_id from marts.dim_account_sets as s "
        "join raw.cala_balance_history as h on h.account_id = s.account_set_id "
        "where s.subtree_depth >= 2 group by 1 having count(distinct h.recorded_at) >= 2 "
        "order by 1 limit 1"
    ).fetchone()
    if picked is None:
        pytest.skip("no nested set with balances written at two instants in these fixtures")
    set_id = picked[0]
    member_id, added_seq, added_at = conn.sql(
        "select member_id, valid_from_sequence, valid_from from marts.dim_account_set_members_history "
        "where account_set_id = ? and member_kind = 'account' and depth >= 2 "
        "order by valid_from_sequence desc limit 1",
        params=[set_id],
    ).fetchone()
    first_seq, first_at = conn.sql(
        "select min(e.outbox_sequence), min(e.recorded_at) from marts.fct_entries as e "
        "join marts.dim_account_sets as s on s.journal_id = e.journal_id and s.account_set_id = ? "
        "where e.account_id = ?",
        params=[set_id, member_id],
    ).fetchone()
    # cala's guard as the fixtures show it: the account had not posted before it joined
    assert first_seq > added_seq and first_at >= added_at

    for cutoff, member_in in ((added_at - US, False), (first_at - US, False), (first_at, True)):
        expected, contributors = expected_set_balances(conn, set_id, cutoff)
        assert (member_id in contributors) is member_in, cutoff
        assert expected == cala_set_balances(conn, set_id, cutoff), cutoff
        assert set_mismatches(reconcile(as_of=cutoff.isoformat(), **paths)) == [], cutoff
    assert expected, "the last cutoff has a set balance to compare"


def test_as_of_set_control_is_green_at_every_membership_change_and_set_balance_write(paths, conn):
    """No set mismatch anywhere on the fixture timeline. The leaf control's
    as-of mismatches (backdated entries, concurrent postings; see the README)
    touch no set member."""
    cutoffs = {t for (t,) in conn.sql("select distinct recorded_at from staging.stg_cala_account_set_members").fetchall()}
    for (t,) in conn.sql(
        "select distinct h.recorded_at from raw.cala_balance_history as h "
        "join marts.dim_account_sets as s on s.account_set_id = h.account_id"
    ).fetchall():
        cutoffs |= {t - US, t}
    assert cutoffs
    dirty = {}
    for cutoff in sorted(cutoffs):
        sets = reconcile(as_of=cutoff.isoformat(), **paths)["controls"][1]
        if sets["mismatch_count"]:
            dirty[cutoff] = sets["rows_by_status"]
    assert dirty == {}


def test_membership_history_around_the_one_removal(conn):
    """The fixtures hold one removal: an account leaves a set that sits inside
    a parent, then joins the parent directly. The history closes every path
    through the set it left at the removal and opens the direct one after."""
    removed = conn.sql(
        "select outbox_sequence, account_set_id, member_id from staging.stg_cala_account_set_members "
        "where membership_change = 'removed'"
    ).fetchall()
    if len(removed) != 1:
        pytest.skip("these fixtures do not hold exactly one membership removal")
    removed_seq, left_set, member_id = removed[0]
    rows = conn.sql(
        "select account_set_id, depth, valid_from_sequence, valid_to_sequence, is_current "
        "from marts.dim_account_set_members_history where member_id = ? order by valid_from_sequence, depth",
        params=[member_id],
    ).fetchall()
    closed = [r for r in rows if not r[4]]
    assert closed and all(r[3] == removed_seq for r in closed)
    assert any(r[0] == left_set and r[1] == 1 for r in closed)
    assert any(r[1] > 1 for r in closed), "the path through the set it left closes too"
    assert [r for r in rows if r[4]] and all(r[2] > removed_seq for r in rows if r[4])
    # cala could only remove it because it had never posted in that journal
    assert conn.sql(
        "select count(*) from marts.fct_entries as e join marts.dim_account_sets as s "
        "on s.journal_id = e.journal_id and s.account_set_id = ? where e.account_id = ?",
        params=[left_set, member_id],
    ).fetchone()[0] == 0


@pytest.fixture(scope="module")
def removal_scenario(conn, manifest_path, duckdb_path, tmp_path_factory):
    """A copy of the warehouse in which the removed account posts.

    In the fixtures it never posts (cala would have refused the removal).
    Here it posts in the set's journal after it left the set and joined the
    parent directly, which cala allows: once dated after that, once
    backdated into its old membership, once backdated to before it was ever
    a member. A fourth posting sits before the account joined anything;
    cala would then have refused the add, but the rule is the same: a
    posting rolls only into sets its account was in when it was posted.
    """
    removed = conn.sql(
        "select outbox_sequence, account_set_id, member_id, recorded_at "
        "from staging.stg_cala_account_set_members where membership_change = 'removed'"
    ).fetchall()
    if len(removed) != 1:
        pytest.skip("these fixtures do not hold exactly one membership removal")
    removed_seq, left_set, member_id, removed_at = removed[0]
    added_seq, added_at = conn.sql(
        "select outbox_sequence, recorded_at from staging.stg_cala_account_set_members "
        "where account_set_id = ? and member_id = ? and membership_change = 'added' and outbox_sequence < ? "
        "order by outbox_sequence desc limit 1",
        params=[left_set, member_id, removed_seq],
    ).fetchone()
    rejoined = conn.sql(
        "select account_set_id, recorded_at from staging.stg_cala_account_set_members "
        "where member_id = ? and membership_change = 'added' and outbox_sequence > ? "
        "order by outbox_sequence limit 1",
        params=[member_id, removed_seq],
    ).fetchone()
    if rejoined is None:
        pytest.skip("the removed account joins no other set afterwards")
    parent, rejoined_at = rejoined
    journal_id = conn.sql(
        "select journal_id from marts.dim_account_sets where account_set_id = ?", params=[left_set]
    ).fetchone()[0]
    busy = conn.sql(
        "select (select count(*) from marts.fct_entries where journal_id = ?) "
        "+ (select count(*) from raw.cala_balance_history where journal_id = ?)",
        params=[journal_id, journal_id],
    ).fetchone()[0]
    if busy:
        pytest.skip("the scenario needs a journal nothing posted in")
    last_seq = conn.sql("select max(sequence) from raw.cala_persistent_outbox_events").fetchone()[0]
    postings = {
        # name: (units, outbox_sequence, recorded_at)
        "before_any_add": (Decimal(1), added_seq - 1, added_at - dt.timedelta(seconds=1)),
        "after_rejoin": (Decimal(10), last_seq + 1, rejoined_at + dt.timedelta(seconds=1)),
        "backdated_into_old_membership": (Decimal(100), last_seq + 2, added_at + (removed_at - added_at) / 2),
        "backdated_before_any_add": (Decimal(1000), last_seq + 3, added_at - dt.timedelta(milliseconds=500)),
    }

    copy = tmp_path_factory.mktemp("removal") / Path(duckdb_path).name
    shutil.copyfile(duckdb_path, copy)
    if Path(f"{duckdb_path}.wal").exists():
        shutil.copyfile(f"{duckdb_path}.wal", f"{copy}.wal")
    rw = duckdb.connect(str(copy))
    for name, (units, seq, at) in postings.items():
        rw.execute(
            "insert into marts.fct_entries by name select "
            "? as entry_id, ? as journal_id, ? as account_id, 'USD' as currency, 'settled' as layer, "
            "'debit' as direction, cast(? as decimal(38, 18)) as units, "
            "cast(? as decimal(38, 18)) as debit_units, cast(0 as decimal(38, 18)) as credit_units, "
            "cast(? as timestamp) as recorded_at, ? as outbox_sequence",
            [f"synthetic-{name}", journal_id, member_id, units, units, at, seq],
        )
    rw.close()
    return {
        "paths": {"manifest_path": manifest_path, "duckdb_path": copy},
        "left_set": left_set,
        "parent": parent,
        "member_id": member_id,
        "journal_id": journal_id,
        "added_at": added_at,
        "postings": postings,
    }


def test_as_of_postings_roll_up_by_the_membership_they_were_posted_under(removal_scenario):
    """Around the removal and the rejoin. The set the account left never
    receives a posting made after it left, not even one dated inside its old
    membership. The parent receives every posting made after the rejoin from
    the cutoff its recorded_at falls under, backdated or not, exactly as the
    leaf does. The posting from before any add reaches no set. Each figure
    is checked against the hand replay, for every set in the journal."""
    sc = removal_scenario
    p = sc["postings"]
    conn = duckdb.connect(str(sc["paths"]["duckdb_path"]), read_only=True)
    sets_in_journal = [
        s for (s,) in conn.sql(
            "select account_set_id from marts.dim_account_sets where journal_id = ?", params=[sc["journal_id"]]
        ).fetchall()
    ]
    cutoffs = {
        "before_any_add": (sc["added_at"] - dt.timedelta(milliseconds=250), ["backdated_before_any_add"]),
        "inside_old_membership": (
            p["backdated_into_old_membership"][2],
            ["backdated_before_any_add", "backdated_into_old_membership"],
        ),
        "after_rejoin": (
            p["after_rejoin"][2],
            ["backdated_before_any_add", "backdated_into_old_membership", "after_rejoin"],
        ),
    }
    for label, (cutoff, in_parent) in cutoffs.items():
        r = reconcile(as_of=cutoff.isoformat(), **sc["paths"])
        # cala never saw these postings, so every set they reach reports them
        got = {
            m["account_set_id"]: (Decimal(m["warehouse_dr_balance"]), Decimal(m["warehouse_cr_balance"]))
            for m in set_mismatches(r)
            if m["journal_id"] == sc["journal_id"]
        }
        assert all(m["status"] == "missing_in_cala" for m in set_mismatches(r)), label
        assert got == {sc["parent"]: (sum(p[n][0] for n in in_parent), Decimal(0))}, label
        assert sc["left_set"] not in got, label
        for set_id in sets_in_journal:
            expected, _ = expected_set_balances(conn, set_id, cutoff)
            assert expected == ({("USD", "settled"): got[set_id]} if set_id in got else {}), (label, set_id)
        # the leaf reports every posting dated by the cutoff, the one before any add included
        leaf = [
            Decimal(m["warehouse_dr_balance"]) for m in r["mismatches"]
            if m["control"] == "assert_balances_reconcile" and m["account_id"] == sc["member_id"]
        ]
        assert leaf == [sum(units for units, _, at in p.values() if at <= cutoff)], label
    conn.close()


def test_without_as_of_the_set_control_still_reads_the_current_closure(removal_scenario):
    """Without as_of nothing changed: the set control rolls fct_account_balances
    up through dim_account_set_members, which the synthetic postings did not touch."""
    r = reconcile(**removal_scenario["paths"])
    assert r["sources"]["membership"] == "dim_account_set_members"
    assert r["mismatches"] == []
