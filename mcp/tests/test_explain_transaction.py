"""explain_transaction over the built warehouse: a transaction's lines matched
to the template entries that produced them.

Runs on both CI paths: the seeded warehouse, and the extracted one after an
account and its entries were erased. Assertions on personal fields read the
erasure log first instead of assuming either.
"""

import asyncio
import json
from decimal import Decimal

import duckdb
import pytest

from cala_mcp.manifest import Manifest
from cala_mcp.server import build_server
from cala_mcp.tools import describe_model, explain_transaction

MULTI_CURRENCY_TEMPLATE = "VWwo7jCDoJGgk8lEVaSgw5qwKpNEAgBO"


@pytest.fixture(scope="module")
def conn(duckdb_path):
    c = duckdb.connect(str(duckdb_path), read_only=True)
    yield c
    c.close()


def first_transaction_of(conn, code):
    row = conn.execute(
        "select t.transaction_id from marts.fct_transactions as t "
        "join marts.dim_tx_templates as d on d.tx_template_id = t.tx_template_id "
        "where d.code = ? order by t.created_at, t.transaction_id limit 1",
        [code],
    ).fetchone()
    assert row, f"no transaction posted with template {code}"
    return row[0]


def literal(expr):
    """'TEST_BTC_DR' -> TEST_BTC_DR, decimal('1290') -> 1290, SETTLED -> settled."""
    if expr.startswith("decimal('"):
        return Decimal(expr[len("decimal('"):-2])
    if expr.startswith("'"):
        return expr[1:-1]
    return expr.lower()


def test_template_marts_state_their_grain(paths):
    assert describe_model("dim_tx_templates", **paths)["grain"] == ["tx_template_id", "template_version"]
    entries = describe_model("dim_tx_template_entries", **paths)
    assert entries["grain"] == ["tx_template_id", "template_version", "entry_position"]
    assert entries["undocumented_columns"] == []


def test_multi_currency_multi_layer_transaction(paths, conn):
    tx_id = first_transaction_of(conn, MULTI_CURRENCY_TEMPLATE)
    out = explain_transaction(tx_id, **paths)

    assert out["transaction"]["transaction_id"] == tx_id
    assert out["transaction"]["entry_count"] == 6
    tmpl = out["template"]
    assert tmpl["code"] == MULTI_CURRENCY_TEMPLATE
    assert tmpl["template_version"] == 1 and tmpl["version_count"] == 1
    assert tmpl["version_attribution"] == "the template's only version"
    assert [p["name"] for p in tmpl["params"]] == ["recipient", "sender", "journal_id", "effective"]
    assert tmpl["transaction"]["journal_id"] == "params.journal_id"
    assert [e["position"] for e in tmpl["entries"]] == [1, 2, 3, 4, 5, 6]

    lines = out["lines"]
    assert [ln["position"] for ln in lines] == [1, 2, 3, 4, 5, 6]
    assert {(ln["currency"], ln["layer"]) for ln in lines} == {
        ("BTC", "settled"), ("USD", "settled"), ("USD", "pending")
    }
    assert out["all_lines_matched"] is True
    assert out["unmatched_lines"] == [] and out["unmatched_template_entries"] == []
    by_position = {e["position"]: e for e in tmpl["entries"]}
    for ln in lines:
        assert ln["match"]["status"] == "matched"
        assert ln["template_entry_position"] == ln["position"]
        entry = by_position[ln["position"]]
        # every constant field of the template entry is what was posted
        assert ln["entry_type"] == literal(entry["entry_type"])
        assert ln["layer"] == literal(entry["layer"]) and ln["direction"] == literal(entry["direction"])
        assert ln["currency"] == literal(entry["currency"])
        assert isinstance(ln["units"], str) and Decimal(ln["units"]) == literal(entry["units"])
        assert ln["match"]["checks"] == {
            "entry_type": True, "account_id": None, "layer": True,
            "direction": True, "currency": True, "units": True,
        }
        # the account comes from the param, so it is not checkable; its name is dim_accounts' current row
        assert entry["account_id"] in ("params.sender", "params.recipient")
        code, name = conn.execute(
            "select code, name from marts.dim_accounts where account_id = ? and is_current", [ln["account_id"]]
        ).fetchone()
        assert (ln["account_code"], ln["account_name"]) == (code, name)

    # debits = credits per (currency, layer), exact decimals as strings
    assert out["totals_grain"] == ["currency", "layer"]
    assert [(t["currency"], t["layer"]) for t in out["totals"]] == [
        ("BTC", "settled"), ("USD", "pending"), ("USD", "settled")
    ]
    assert [t["total_debits"] for t in out["totals"]] == ["1290", "100", "100"]
    for t in out["totals"]:
        assert t["total_debits"] == t["total_credits"] and t["difference"] == "0"
        assert t["is_balanced"] is True and t["entry_count"] == 2
    assert out["is_balanced"] is True
    json.dumps(out)


def test_every_template_version_explains_its_transactions(paths, conn):
    """One transaction per (template, version): every line pairs with the
    template entry at its position and every constant agrees. The dbt
    control assert_entries_match_their_template checks all of them."""
    sample = conn.execute(
        "select tx_template_id, tx_template_version, min(transaction_id) "
        "from marts.fct_transactions group by 1, 2 order by 1, 2"
    ).fetchall()
    assert len(sample) >= 40
    for template_id, version, tx_id in sample:
        out = explain_transaction(tx_id, **paths)
        assert out["template"]["tx_template_id"] == template_id
        assert out["template"]["template_version"] == version
        assert out["all_lines_matched"] is True, (tx_id, out["unmatched_lines"], out["unmatched_template_entries"])
        assert len(out["lines"]) == out["template"]["entry_count"] == out["transaction"]["entry_count"]
        assert out["is_balanced"] is True
        assert all(t["difference"] == "0" for t in out["totals"])
        # the template states entry_type as a constant everywhere in the fixtures
        assert all(ln["match"]["checks"]["entry_type"] is True for ln in out["lines"])


def test_the_control_agrees(paths, conn):
    node = Manifest.load(paths["manifest_path"]).test("assert_entries_match_their_template")
    compiled = node.get("compiled_code")
    if not compiled:
        pytest.skip("assert_entries_match_their_template has no compiled_code; run `make build`")
    assert conn.sql(compiled).fetchall() == []


def test_the_template_written_twice_attributes_each_transaction_to_its_version(paths, conn):
    """One fixture template has two events (cala's cache test writes the
    second by SQL, changing the transaction description to a constant). The
    transaction posted before it was built from version 1, the one after
    from version 2, and each carries the description its version states."""
    template_id = conn.execute(
        "select tx_template_id from marts.dim_tx_templates group by 1 having count(*) > 1"
    ).fetchone()[0]
    txs = conn.execute(
        "select transaction_id from marts.fct_transactions where tx_template_id = ? order by created_at",
        [template_id],
    ).fetchall()
    erased = {r[0] for r in conn.execute("select entity_id from marts.fct_erasures").fetchall()}
    explained = [explain_transaction(t[0], **paths) for t in txs]
    assert [o["template"]["template_version"] for o in explained] == [1, 2]
    for out in explained:
        tmpl = out["template"]
        assert tmpl["version_count"] == 2
        assert "valid at the transaction's created_at" in tmpl["version_attribution"]
        assert tmpl["cala_version"] == 1  # cala writes 1 on every template; the sequence is the version
        assert out["all_lines_matched"] is True
        if out["transaction_id"] not in erased:
            expr = tmpl["transaction"]["description"]
            assert out["transaction"]["description"] == (literal(expr) if expr else None)
    assert explained[0]["template"]["is_current"] is False and explained[1]["template"]["is_current"] is True


def test_posted_personal_fields_come_from_the_line_only(paths, conn):
    """description / metadata / account name are what the entities hold now:
    null after an erasure, never refilled from the template or another copy."""
    erased_entry = conn.execute(
        "select f.entity_id, e.transaction_id from marts.fct_erasures as f "
        "join marts.fct_entries as e on e.entry_id = f.entity_id where f.entity_kind = 'entry' "
        "order by f.entity_id limit 1"
    ).fetchone()
    if erased_entry is not None:  # the CI extract path: an account and its entries were erased
        entry_id, tx_id = erased_entry
    else:  # the seeds: nothing is erased; the template's entry 1 carries metadata
        tx_id = first_transaction_of(conn, MULTI_CURRENCY_TEMPLATE)
        entry_id = None
    out = explain_transaction(tx_id, **paths)
    stored = {
        r[0]: (r[1], r[2])
        for r in conn.execute(
            "select entry_id, description, metadata from marts.fct_entries where transaction_id = ?", [tx_id]
        ).fetchall()
    }
    for ln in out["lines"]:
        assert (ln["description"], ln["metadata"]) == stored[ln["entry_id"]]
    header = conn.execute(
        "select description, external_id, metadata from marts.fct_transactions where transaction_id = ?", [tx_id]
    ).fetchone()
    t = out["transaction"]
    assert (t["description"], t["external_id"], t["metadata"]) == header

    if entry_id is not None:
        line = next(ln for ln in out["lines"] if ln["entry_id"] == entry_id)
        assert line["description"] is None and line["metadata"] is None
        assert {"entity_kind": "entry", "entity_id": entry_id} in out["erased_entities"]
        assert "erased" in out["note"]
        account_erased = conn.execute(
            "select count(*) from marts.fct_erasures where entity_id = ? and entity_kind in ('account', 'account_set')",
            [line["account_id"]],
        ).fetchone()[0]
        if account_erased:
            assert line["account_name"] is None
    else:
        first = out["lines"][0]
        assert out["template"]["entries"][0]["metadata"] == '{"sender": params.sender}'
        assert json.loads(first["metadata"]) == {"sender": first["account_id"]}
        assert out["erased_entities"] == [] and "note" not in out


def test_unknown_transaction_raises(paths):
    with pytest.raises(ValueError, match="not in fct_transactions"):
        explain_transaction("00000000-0000-0000-0000-000000000000", **paths)


def call(tool, **arguments):
    from mcp.client import Client

    async def go():
        async with Client(build_server()) as client:
            return await client.call_tool(tool, arguments)

    return asyncio.run(go())


def test_explain_transaction_over_the_wire(paths, conn):
    tx_id = first_transaction_of(conn, MULTI_CURRENCY_TEMPLATE)
    result = call("explain_transaction", transaction_id=tx_id)
    assert not result.is_error
    body = json.loads(result.content[0].text)
    assert body == result.structured_content
    assert body["template"]["code"] == MULTI_CURRENCY_TEMPLATE
    assert body["all_lines_matched"] is True and len(body["lines"]) == 6
    assert all(isinstance(ln["units"], str) for ln in body["lines"])
    assert all(isinstance(t["total_debits"], str) for t in body["totals"])

    missing = call("explain_transaction", transaction_id="not-a-transaction")
    assert missing.is_error
    assert "not in fct_transactions" in missing.content[0].text
