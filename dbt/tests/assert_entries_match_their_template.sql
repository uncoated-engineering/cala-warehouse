-- Provenance control: every posted line is the template entry that produced
-- it, and every template entry produced a line.
--
-- cala builds a transaction by walking its template's entries in order and
-- gives the n-th one sequence n (prep_entries, cala-ledger/src/tx_template/
-- mod.rs). So for every transaction, with the template version
-- fct_transactions attributes it to, the lines and the template entries
-- pair one-to-one on entry_sequence = entry_position, and every field the
-- template states as a CEL constant (entry_type, account, layer, direction,
-- currency, units) equals what was posted. Fields the template computes from
-- params are not checked here; description and metadata never are, being
-- personal fields an erasure may have nulled.
--
-- A row here is a transaction with no attributable template version, a line
-- without a template entry, a template entry without a line, or a constant
-- that disagrees. It means the version attribution is wrong (a template
-- written to directly, a caller-supplied clock) or cala posted something its
-- template did not say. explain_transaction matches lines by the same rule.
{% set constants = ['entry_type', 'account_id', 'layer', 'direction', 'currency', 'units'] %}

with transactions as (

    select
        transaction_id,
        tx_template_id,
        tx_template_version
    from {{ ref('fct_transactions') }}

),

lines as (

    select
        e.transaction_id,
        e.entry_id,
        e.entry_sequence,
        {%- for field in constants %}
        e.{{ field }}{% if not loop.last %},{% endif %}
        {%- endfor %}
    from {{ ref('fct_entries') }} as e

),

template_lines as (

    select
        t.transaction_id,
        te.entry_position,
        {%- for field in constants %}
        te.{{ field }}_literal{% if not loop.last %},{% endif %}
        {%- endfor %}
    from transactions as t
    inner join {{ ref('dim_tx_template_entries') }} as te
        on  te.tx_template_id = t.tx_template_id
        and te.template_version = t.tx_template_version

),

paired as (

    select
        coalesce(l.transaction_id, tl.transaction_id)           as transaction_id,
        l.entry_id,
        coalesce(l.entry_sequence, tl.entry_position)           as position,
        case
            when tl.entry_position is null then 'line_without_template_entry'
            when l.entry_id is null then 'template_entry_without_line'
            {%- for field in constants %}
            when tl.{{ field }}_literal is not null
             and tl.{{ field }}_literal <> l.{{ field }} then 'template_{{ field }}_differs'
            {%- endfor %}
        end                                                     as problem
    from lines as l
    full outer join template_lines as tl
        on  tl.transaction_id = l.transaction_id
        and tl.entry_position = l.entry_sequence

),

unattributed as (

    select
        transaction_id,
        cast(null as {{ dbt.type_string() }})                   as entry_id,
        cast(null as {{ dbt.type_int() }})                      as position,
        'no_template_version'                                   as problem
    from transactions
    where tx_template_version is null

)

select
    transaction_id,
    entry_id,
    position,
    problem
from paired
where problem is not null

union all

select
    transaction_id,
    entry_id,
    position,
    problem
from unattributed
