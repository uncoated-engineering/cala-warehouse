{#-
  The quality layer's recorder. Two hooks, wired in dbt_project.yml:

    on-run-start  quality_ensure_tables()          create quality.* if missing
    on-run-end    quality_record_results(results)  append what this invocation did

  Every dbt invocation (build, run, test) then leaves three kinds of facts
  behind, keyed by invocation_id: one row per test result, one row per model
  built with its row count, and the freshness of the two source streams that
  drive everything else. The models under models/staging/stg_quality_* and
  the `quality`-tagged marts turn those rows into KPIs tracked over time.

  Rules: the hooks record, they never gate. Nothing here raises on a failed
  test; the build's own exit code already carries that. Inserts are batched
  (one statement per table) so the cost on BigQuery is one small job each.

  Who records: by default only an invocation of this project itself. dbt
  also runs an installed package's hooks, so a project that installs this
  one would otherwise get a `quality` schema it never asked for, holding its
  own tests. It opts in with vars: {cala_warehouse_record_quality: true};
  the same var set to false switches recording off here too. When it is
  off, nothing is created, and stg_quality_* read empty, typed relations
  through optional_source().
-#}

{% macro quality_recording_enabled() -%}
  {%- set flag = var('cala_warehouse_record_quality', none) -%}
  {%- if flag is none -%}
    {{ return(project_name == 'cala_warehouse') }}
  {%- endif -%}
  {{ return((flag | string | lower) in ['true', '1', 'yes']) }}
{%- endmacro %}

{% macro quality_relation(identifier) -%}
  {{ return(api.Relation.create(database=target.database, schema='quality', identifier=identifier)) }}
{%- endmacro %}

{#- The shape of the three tables, for the DDL below and for the empty
    relation optional_source() stands in with when recording is off. -#}
{% macro quality_columns(identifier) -%}
  {{ return({
    'dbt_test_results': [
      ('invocation_id',     dbt.type_string()),
      ('run_started_at',    dbt.type_timestamp()),
      ('test_unique_id',    dbt.type_string()),
      ('test_name',         dbt.type_string()),
      ('test_kind',         dbt.type_string()),
      ('generic_test_name', dbt.type_string()),
      ('tested_model',      dbt.type_string()),
      ('status',            dbt.type_string()),
      ('failures',          dbt.type_bigint()),
      ('execution_time_s',  dbt.type_float()),
      ('message',           dbt.type_string()),
      ('recorded_at',       dbt.type_timestamp()),
    ],
    'model_row_counts': [
      ('invocation_id',  dbt.type_string()),
      ('run_started_at', dbt.type_timestamp()),
      ('model_name',     dbt.type_string()),
      ('relation_name',  dbt.type_string()),
      ('row_count',      dbt.type_bigint()),
      ('recorded_at',    dbt.type_timestamp()),
    ],
    'source_freshness': [
      ('invocation_id',   dbt.type_string()),
      ('run_started_at',  dbt.type_timestamp()),
      ('source_table',    dbt.type_string()),
      ('max_recorded_at', dbt.type_timestamp()),
      ('max_sequence',    dbt.type_bigint()),
      ('lag_seconds',     dbt.type_bigint()),
      ('recorded_at',     dbt.type_timestamp()),
    ],
  }[identifier]) }}
{%- endmacro %}


{% macro quality_ensure_tables() %}
  {% if execute and quality_recording_enabled() %}
    {% do adapter.create_schema(quality_relation('dbt_test_results')) %}
    {% for identifier in ['dbt_test_results', 'model_row_counts', 'source_freshness'] %}
      {% call statement('quality_ensure_' ~ identifier) %}
        create table if not exists {{ quality_relation(identifier) }} (
          {%- for name, type in quality_columns(identifier) %}
            {{ name }} {{ type }}{% if not loop.last %},{% endif %}
          {%- endfor %}
        )
      {% endcall %}
    {% endfor %}
    {# statement() opens a transaction; a hook whose rendered SQL is empty
       never commits it, so commit here. #}
    {% do adapter.commit() %}
  {% endif %}
{% endmacro %}


{#- SQL literal helpers. Strings: length capped, quoted by the adapter's own
    rules (sql_string in cross_db.sql). Timestamps: naive UTC text cast to
    the adapter's timestamp type. -#}
{% macro quality_str(value, max_len=1000) -%}
  {%- if value is none -%}
    cast(null as {{ dbt.type_string() }})
  {%- else -%}
    {{ sql_string((value | string)[:max_len]) }}
  {%- endif -%}
{%- endmacro %}

{% macro quality_ts(value) -%}
  {%- if value is none -%}
    cast(null as {{ dbt.type_timestamp() }})
  {%- else -%}
    cast('{{ value }}' as {{ dbt.type_timestamp() }})
  {%- endif -%}
{%- endmacro %}

{% macro quality_num(value, type) -%}
  {%- if value is none -%}
    cast(null as {{ type }})
  {%- else -%}
    cast({{ value }} as {{ type }})
  {%- endif -%}
{%- endmacro %}

{% macro quality_utc_text(datetime_value) -%}
  {{ return(datetime_value.astimezone(modules.pytz.utc).strftime('%Y-%m-%d %H:%M:%S.%f')) }}
{%- endmacro %}

{#- The model or source a test is attached to, by name. Generic tests carry
    `attached_node`; singular tests only their depends_on list, which names
    one subject only when the test reads one relation. A control that joins
    several (assert_balances_reconcile reads three) has no single subject,
    and naming the first dependency would blame an arbitrary one. -#}
{% macro quality_tested_model(node) -%}
  {%- set attached = node.attached_node if node.attached_node is defined else none -%}
  {%- if attached -%}
    {{ return(attached.split('.')[-1]) }}
  {%- endif -%}
  {%- set subjects = [] -%}
  {%- for dep in node.depends_on.nodes if dep.startswith('model.') or dep.startswith('source.') -%}
    {%- do subjects.append(dep.split('.')[-1]) -%}
  {%- endfor -%}
  {{ return(subjects[0] if subjects | length == 1 else none) }}
{%- endmacro %}


{% macro quality_record_results(results) %}
  {% if execute and quality_recording_enabled() %}
    {% set started = quality_utc_text(run_started_at) %}
    {% set now = modules.datetime.datetime.now(modules.pytz.utc).strftime('%Y-%m-%d %H:%M:%S.%f') %}

    {# --- tests --------------------------------------------------------- #}
    {% set test_rows = [] %}
    {% for result in results if result.node.resource_type == 'test' %}
      {% set node = result.node %}
      {% set is_generic = node.test_metadata is defined and node.test_metadata %}
      {#- For a test that ran, dbt's message is its own template ("Got 3
          results, configured to fail if != 0"). For one that errored it is
          the database's error text, which quotes the value that broke it
          (DuckDB: "Could not convert string '<an account name>' to INT32").
          These tables are append-only and outside every erasure, so only
          the template is kept; the error itself stays in dbt's own logs. -#}
      {% set status = result.status | string %}
      {% set message = result.message if status in ['fail', 'warn'] else none %}
      {% do test_rows.append(
        "(" ~ quality_str(invocation_id) ~ ", " ~ quality_ts(started) ~ ", "
        ~ quality_str(node.unique_id) ~ ", " ~ quality_str(node.name) ~ ", "
        ~ quality_str('generic' if is_generic else 'singular') ~ ", "
        ~ quality_str(node.test_metadata.name if is_generic else none) ~ ", "
        ~ quality_str(quality_tested_model(node)) ~ ", "
        ~ quality_str(status) ~ ", "
        ~ quality_num(result.failures, dbt.type_bigint()) ~ ", "
        ~ quality_num(result.execution_time, dbt.type_float()) ~ ", "
        ~ quality_str(message) ~ ", " ~ quality_ts(now) ~ ")"
      ) %}
    {% endfor %}
    {% if test_rows %}
      {% call statement('quality_insert_test_results') %}
        insert into {{ quality_relation('dbt_test_results') }}
          (invocation_id, run_started_at, test_unique_id, test_name, test_kind, generic_test_name,
           tested_model, status, failures, execution_time_s, message, recorded_at)
        values {{ test_rows | join(',\n               ') }}
      {% endcall %}
    {% endif %}

    {# --- row counts ---------------------------------------------------- #}
    {# The quality marts themselves are skipped: they grow by construction
       on every run and would flag their own drift. All counts are taken in
       one query (a union of count(*)), so BigQuery runs one job per
       invocation instead of one per model. #}
    {% set counted_nodes = [] %}
    {% for result in results
       if result.node.resource_type == 'model'
       and (result.status | string) == 'success'
       and result.node.config.materialized != 'ephemeral'
       and 'quality' not in result.node.tags %}
      {% do counted_nodes.append(result.node) %}
    {% endfor %}
    {% set count_rows = [] %}
    {% if counted_nodes %}
      {% set count_sql %}
        {%- for node in counted_nodes %}
        select {{ quality_str(node.name) }} as model_name, count(*) as n from {{ node.relation_name }}
        {%- if not loop.last %}
        union all
        {%- endif %}
        {%- endfor %}
      {% endset %}
      {% set counts = {} %}
      {% for row in run_query(count_sql).rows %}
        {% do counts.update({row[0]: row[1]}) %}
      {% endfor %}
      {% for node in counted_nodes %}
        {% do count_rows.append(
          "(" ~ quality_str(invocation_id) ~ ", " ~ quality_ts(started) ~ ", "
          ~ quality_str(node.name) ~ ", " ~ quality_str(node.relation_name) ~ ", "
          ~ quality_num(counts.get(node.name), dbt.type_bigint()) ~ ", " ~ quality_ts(now) ~ ")"
        ) %}
      {% endfor %}
    {% endif %}
    {% if count_rows %}
      {% call statement('quality_insert_row_counts') %}
        insert into {{ quality_relation('model_row_counts') }}
          (invocation_id, run_started_at, model_name, relation_name, row_count, recorded_at)
        values {{ count_rows | join(',\n               ') }}
      {% endcall %}
    {% endif %}

    {# --- freshness ----------------------------------------------------- #}
    {# Only for invocations that built or tested something: a bare `dbt seed`
       would otherwise leave an invocation with freshness and nothing else. #}
    {% if test_rows or count_rows %}
      {% set fresh_rows = [] %}
      {% for source_table, seq_col in [('cala_entry_events', none), ('cala_persistent_outbox_events', 'sequence')] %}
        {% set rel = source('cala', source_table) %}
        {% if load_relation(rel) is not none %}
          {% set seq_expr = 'max(' ~ seq_col ~ ')' if seq_col else 'null' %}
          {% set fresh = run_query(
            'select max(recorded_at), ' ~ seq_expr ~ ', '
            ~ seconds_between('max(recorded_at)', quality_ts(started)) ~ ' from ' ~ rel
          ) %}
          {% set row = fresh.rows[0] if fresh and fresh.rows else none %}
          {% if row %}
            {% do fresh_rows.append(
              "(" ~ quality_str(invocation_id) ~ ", " ~ quality_ts(started) ~ ", "
              ~ quality_str(source_table) ~ ", "
              ~ quality_ts(row[0].strftime('%Y-%m-%d %H:%M:%S.%f') if row[0] is not none else none) ~ ", "
              ~ quality_num(row[1], dbt.type_bigint()) ~ ", "
              ~ quality_num(row[2], dbt.type_bigint()) ~ ", " ~ quality_ts(now) ~ ")"
            ) %}
          {% endif %}
        {% endif %}
      {% endfor %}
      {% if fresh_rows %}
        {% call statement('quality_insert_freshness') %}
          insert into {{ quality_relation('source_freshness') }}
            (invocation_id, run_started_at, source_table, max_recorded_at, max_sequence, lag_seconds, recorded_at)
          values {{ fresh_rows | join(',\n               ') }}
        {% endcall %}
      {% endif %}
    {% endif %}
    {% do adapter.commit() %}
  {% endif %}
{% endmacro %}
