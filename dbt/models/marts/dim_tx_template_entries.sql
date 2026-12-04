-- grain: one row per template entry (tx_template_id, template_version, entry_position)
--
-- The entries of every template version, exploded from the JSON array in
-- array order. cala builds a posting's lines by walking this array and gives
-- the n-th entry sequence n (prep_entries in cala-ledger/src/tx_template/
-- mod.rs), so entry_position here equals fct_entries.entry_sequence of the
-- line it produced. That is the matching rule explain_transaction and
-- assert_entries_match_their_template use.
--
-- Every field is CEL source (`*_expr`). Where the source is one constant,
-- the `*_literal` column holds its value in the form fct_entries stores it
-- (layer and direction lowercased, units as a decimal), so a posted line can
-- be checked against its template without evaluating CEL. A null literal
-- means the field is computed (params.sender, ...), not that it is empty.
with templates as (

    select * from {{ ref('stg_cala_tx_templates') }}

),

exploded as (

    {{ unnest_json_array('templates', 'entry_definitions', '', ['tx_template_id', 'sequence']) }}

),

renamed as (

    select
        tx_template_id,
        sequence                                                as template_version,
        position                                                as entry_position,
        {{ json_string('element', 'entry_type') }}              as entry_type_expr,
        {{ json_string('element', 'account_id') }}              as account_id_expr,
        {{ json_string('element', 'layer') }}                   as layer_expr,
        {{ json_string('element', 'direction') }}               as direction_expr,
        {{ json_string('element', 'units') }}                   as units_expr,
        {{ json_string('element', 'currency') }}                as currency_expr,
        {{ json_string('element', 'description') }}             as description_expr,
        {{ json_string('element', 'metadata') }}                as metadata_expr
    from exploded

),

final as (

    select
        tx_template_id,
        template_version,
        entry_position,
        entry_type_expr,
        account_id_expr,
        layer_expr,
        direction_expr,
        units_expr,
        currency_expr,
        description_expr,
        metadata_expr,
        {{ cel_literal('entry_type_expr') }}                    as entry_type_literal,
        lower({{ cel_literal('account_id_expr') }})             as account_id_literal,
        lower({{ cel_literal('layer_expr') }})                  as layer_literal,
        lower({{ cel_literal('direction_expr') }})              as direction_literal,
        {{ try_decimal(cel_literal('units_expr')) }}            as units_literal,
        {{ cel_literal('currency_expr') }}                      as currency_literal
    from renamed

)

select * from final
