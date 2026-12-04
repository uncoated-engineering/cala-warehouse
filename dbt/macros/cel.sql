{#-
  CEL source as cala's tx templates store it.

  Every field of a template (entry_type, account_id, layer, units, ...) is a
  CEL expression that cala evaluates per posting against the call's params
  (cala-ledger/src/tx_template/mod.rs). The warehouse does not evaluate CEL.
  It only recognises the expressions that are one constant, which is most of
  them in practice, so a posted line can be checked against its template.
-#}

{#- The value of a CEL expression that is a single constant, as text; null
    when the expression computes anything. Recognised:

      'text'  "text"              a string literal with no quote or backslash inside
      decimal('x') uuid('x') date('x') timestamp('x')
                                  a typed literal, the same rule for x
      SETTLED PENDING ENCUMBRANCE DEBIT CREDIT
                                  the variables cala puts in every CEL context
                                  (cel_context.rs); each holds its own name

    Anything else (params.sender, arithmetic, an escape) is null: unknown,
    never a guess. Plain substr / length / strpos / greatest, with the quote
    characters through sql_string(), so it compiles on DuckDB and BigQuery. -#}
{% macro cel_literal(expr) -%}
case
    when {{ expr }} in ('SETTLED', 'PENDING', 'ENCUMBRANCE', 'DEBIT', 'CREDIT')
        then {{ expr }}
    {%- for quote in ["'", '"'] %}
    when {{ cel_wrapped(expr, quote, quote) }}
        then {{ cel_inner(expr, quote, quote) }}
    {%- endfor %}
    {%- for fn in ['decimal', 'uuid', 'date', 'timestamp'] %}
    when {{ cel_wrapped(expr, fn ~ "('", "')") }}
        then {{ cel_inner(expr, fn ~ "('", "')") }}
    {%- endfor %}
end
{%- endmacro %}

{#- The text between a known prefix and suffix. greatest() keeps the length
    non-negative: BigQuery's substr raises on a negative length, and neither
    engine promises to evaluate a CASE guard first. -#}
{% macro cel_inner(expr, prefix, suffix) -%}
substr({{ expr }}, {{ prefix | length + 1 }}, greatest(length({{ expr }}) - {{ prefix | length + suffix | length }}, 0))
{%- endmacro %}

{#- expr is prefix + text + suffix, and the text holds no quote of either
    kind and no backslash, so it is one literal and not, say, 'a' + 'b'. -#}
{% macro cel_wrapped(expr, prefix, suffix) -%}
(
        length({{ expr }}) >= {{ prefix | length + suffix | length }}
        and substr({{ expr }}, 1, {{ prefix | length }}) = {{ sql_string(prefix) }}
        and substr({{ expr }}, greatest(length({{ expr }}) - {{ suffix | length - 1 }}, 1), {{ suffix | length }}) = {{ sql_string(suffix) }}
        and strpos({{ cel_inner(expr, prefix, suffix) }}, {{ sql_string("'") }}) = 0
        and strpos({{ cel_inner(expr, prefix, suffix) }}, {{ sql_string('"') }}) = 0
        and strpos({{ cel_inner(expr, prefix, suffix) }}, {{ sql_string("\\") }}) = 0
    )
{%- endmacro %}
