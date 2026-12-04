-- Invariant (stricter): debits equal credits within every transaction, for
-- every currency AND every layer independently.
--
-- cala does not document this as a rule; the documented invariant is per
-- (transaction, currency). It is enforced all the same: when cala builds a
-- transaction from its template, prep_entries (cala-ledger/src/tx_template/
-- mod.rs) totals the entries per (currency, layer) and refuses the
-- transaction unless every total is zero. This test checks the posted
-- result against the fixtures. If it ever fails, that is a finding worth
-- writing up, not a reason to delete the test.
select
    transaction_id,
    currency,
    layer,
    sum(debit_units)                                            as total_debits,
    sum(credit_units)                                           as total_credits,
    sum(debit_units) - sum(credit_units)                        as difference
from {{ ref('fct_entries') }}
group by 1, 2, 3
having sum(debit_units) <> sum(credit_units)
