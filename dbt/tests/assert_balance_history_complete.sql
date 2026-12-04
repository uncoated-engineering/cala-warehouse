-- Completeness control: the balance history holds every version cala wrote.
--
-- cala numbers the versions of a (journal_id, account_id, currency) balance
-- 1, 2, 3, ... and writes each version in the same statement that sets
-- cala_current_balances.latest_version to it. If the warehouse copy of the
-- history is complete, then for every key
--     the landed versions are exactly 1..n, with n = latest_version
-- i.e. min(version) = 1, max(version) = count(*) = n, no version twice, and
-- no history key without a current balance or the other way round. The
-- extractor loads this table by version (per key, only the versions above
-- the highest one already landed), so this is to that load what
-- assert_no_sequence_gaps is to the outbox-driven streams.
--
-- A row here means a lost, duplicated or foreign history row. A lost one is
-- a hole in every as-of reconciliation: reconcile(as_of) reads cala's side
-- from the version that was current at the cutoff, and a missing version
-- silently substitutes an older balance for it.
with history as (

    select
        journal_id,
        account_id,
        currency,
        version
    from {{ source('cala', 'cala_balance_history') }}

),

landed as (

    select
        journal_id,
        account_id,
        currency,
        min(version)                                            as min_version,
        max(version)                                            as max_version,
        count(*)                                                as version_count,
        count(distinct version)                                 as distinct_versions
    from history
    group by 1, 2, 3

),

current_balances as (

    select
        journal_id,
        account_id,
        currency,
        latest_version
    from {{ source('cala', 'cala_current_balances') }}

),

compared as (

    select
        coalesce(c.journal_id, l.journal_id)                    as journal_id,
        coalesce(c.account_id, l.account_id)                    as account_id,
        coalesce(c.currency, l.currency)                        as currency,
        c.latest_version,
        l.min_version,
        l.max_version,
        l.version_count,
        l.distinct_versions,
        case
            when c.account_id is null then 'history_without_current_balance'
            when l.account_id is null then 'current_balance_without_history'
            when l.distinct_versions <> l.version_count then 'duplicate_version'
            when l.min_version <> 1
              or l.max_version <> l.version_count then 'version_gap'
            when l.max_version <> c.latest_version then 'latest_version_mismatch'
            else 'ok'
        end                                                     as status
    from current_balances as c
    full outer join landed as l
        on  l.journal_id = c.journal_id
        and l.account_id = c.account_id
        and l.currency   = c.currency

)

select *
from compared
where status <> 'ok'
