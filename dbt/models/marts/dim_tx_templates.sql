-- grain: one row per template VERSION (tx_template_id, template_version), SCD type 2
--
-- template_version is the event sequence: the version cala's posting path
-- re-checks before it posts (max(sequence) of cala_tx_template_events,
-- cala-ledger/src/posting/repo.rs) and whose body it posts with. It is not
-- values.version, which cala hardcodes to 1 (kept as cala_version).
--
-- cala's API writes one event per template; a second only exists when
-- something writes cala_tx_template_events directly. cala's own test
-- a_stale_template_cache_is_refreshed_via_the_fence_version_check does, and
-- the fixtures hold the result: one template, two versions with different
-- bodies, one transaction posted with each. So versions are real and the
-- dimension keeps all of them. valid_from / valid_to are half-open
-- [valid_from, valid_to) on the event's recorded_at; fct_transactions
-- attributes each transaction to the version it was posted with.
with events as (

    select * from {{ ref('stg_cala_tx_templates') }}

),

entry_counts as (

    select
        tx_template_id,
        template_version,
        count(*)                                                as entry_count
    from {{ ref('dim_tx_template_entries') }}
    group by 1, 2

),

versioned as (

    select
        tx_template_id,
        sequence                                                as template_version,
        version                                                 as cala_version,
        code,
        description,
        metadata,
        param_definitions,
        tx_journal_id_expr,
        tx_effective_expr,
        tx_correlation_id_expr,
        tx_external_id_expr,
        tx_description_expr,
        tx_metadata_expr,
        recorded_at                                             as valid_from,
        lead(recorded_at) over (
            partition by tx_template_id order by sequence
        )                                                       as valid_to,
        event_context
    from events

),

final as (

    select
        v.tx_template_id,
        v.template_version,
        v.cala_version,
        v.code,
        v.description,
        v.metadata,
        v.param_definitions,
        v.tx_journal_id_expr,
        v.tx_effective_expr,
        v.tx_correlation_id_expr,
        v.tx_external_id_expr,
        v.tx_description_expr,
        v.tx_metadata_expr,
        coalesce(c.entry_count, 0)                              as entry_count,
        v.valid_from,
        v.valid_to,
        v.valid_to is null                                      as is_current,
        v.event_context
    from versioned as v
    left join entry_counts as c
        on  c.tx_template_id = v.tx_template_id
        and c.template_version = v.template_version

)

select * from final
