-- grain: one row per tx template event (id, sequence)
--
-- A tx template is cala's posting rule: typed params, a transaction header
-- and an ordered list of entries, every field of which is CEL source that
-- cala evaluates per posting. cala's API only ever writes `initialized`
-- (TxTemplateEvent has no other variant) and hardcodes values.version to 1.
-- The version cala's posting path checks is the event SEQUENCE
-- (max(sequence) in cala-ledger/src/posting/repo.rs), so dim_tx_templates
-- versions on `sequence`, not on `version`.
--
-- The params and entries arrays, and the transaction header object, are kept
-- as JSON text; dim_tx_template_entries explodes the entries, and the six
-- header expressions are also unpacked here as `tx_*_expr` columns.
-- es-entity writes no context for templates (`event_context = false`), so
-- event_context is always null; the column is kept like on every stream.
with source as (

    select * from {{ source('cala', 'cala_tx_template_events') }}

),

renamed as (

    select
        id                                                      as tx_template_id,
        sequence,
        event_type,
        {{ json_int('event', 'values.version') }}               as version,
        {{ json_string('event', 'values.code') }}               as code,
        {{ json_string('event', 'values.description') }}        as description,
        {{ json_object('event', 'values.metadata') }}           as metadata,
        {{ json_object('event', 'values.params') }}             as param_definitions,
        {{ json_object('event', 'values.transaction') }}        as transaction_definition,
        {{ json_object('event', 'values.entries') }}            as entry_definitions,
        {{ json_string('event', 'values.transaction.journal_id') }}
                                                                as tx_journal_id_expr,
        {{ json_string('event', 'values.transaction.effective') }}
                                                                as tx_effective_expr,
        {{ json_string('event', 'values.transaction.correlation_id') }}
                                                                as tx_correlation_id_expr,
        {{ json_string('event', 'values.transaction.external_id') }}
                                                                as tx_external_id_expr,
        {{ json_string('event', 'values.transaction.description') }}
                                                                as tx_description_expr,
        {{ json_string('event', 'values.transaction.metadata') }}
                                                                as tx_metadata_expr,
        recorded_at,
        context                                                 as event_context
    from source

)

select * from renamed
