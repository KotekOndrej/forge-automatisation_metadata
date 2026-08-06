"""Offline render testy šablon dbt_model_7_{full,increment,increment_scd2}.sql.j2 (bez DB).

    .venv\\Scripts\\python.exe tests\\test_dbt_model_7_template.py
"""
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from generators.dbt.model_generator import _make_jinja_env, build_scd2_hash_expr

SAMPLE = dict(
    source_name="lh_raw_s4_qs4_c_300",
    table_name="3LT_BILLING_DOCUMENT_HEADER",
    source_columns="CAST([BillingDocument] AS varchar(40)) AS billing_document,\n"
                   "        [__operation_type] AS __operation_type",
    pk_columns="billing_document",
    merge_key_columns="billing_document",
    merge_key_list=["billing_document"],
    business_columns=["billing_document"],
    scd2_hash_expr=build_scd2_hash_expr(["billing_document"]),
    unique_key="['billing_document']",
    output_columns="billing_document,\n        __operation_type,\n        log_pipeline_id",
)


def _render(template="dbt_model_7_full.sql.j2", **overrides):
    params = dict(SAMPLE)
    params.update(overrides)
    env = _make_jinja_env()
    return env.get_template(template).render(**params)


def _render_increment(**overrides):
    return _render("dbt_model_7_increment.sql.j2", **overrides)


def _render_scd2(**overrides):
    return _render("dbt_model_7_increment_scd2.sql.j2", **overrides)


def test_pk_branch_has_dedup():
    sql = _render()
    assert "{{ config(materialized='table') }}" in sql
    assert "{{ source('lh_raw_s4_qs4_c_300', '3LT_BILLING_DOCUMENT_HEADER') }}" in sql
    assert "ROW_NUMBER() OVER (" in sql
    assert "PARTITION BY billing_document" in sql
    assert "ORDER BY __timestamp DESC, __sequence_number DESC" in sql
    assert "WHERE __rn = 1" in sql
    assert "__operation_type <> 'D'" in sql
    assert "-- ═══ CUSTOM CODE — edit below this line ═══" in sql
    assert "SELECT * FROM base" in sql


def test_no_pk_branch_skips_dedup():
    sql = _render(pk_columns="")
    assert "ROW_NUMBER()" not in sql
    assert "__rn" not in sql
    assert "FROM raw_data" in sql
    assert "__operation_type <> 'D'" in sql
    assert "SELECT * FROM base" in sql


# ---------------------------------------------------------------- increment

def _between(sql, start, end):
    """Text mezi prvním výskytem `start` a nejbližším následujícím `end`."""
    i = sql.index(start) + len(start)
    return sql[i:sql.index(end, i)]


def _code_only(sql):
    """SQL bez `--` komentářů – aby se asserty netrefovaly do vysvětlujícího textu."""
    return "\n".join(l for l in sql.splitlines() if not l.lstrip().startswith("--"))


def test_increment_config_merge_and_delete_condition():
    sql = _render_increment()
    assert "materialized='incremental'" in sql
    assert "incremental_strategy='merge'" in sql
    assert "unique_key=['billing_document']" in sql
    assert "on_schema_change='append_new_columns'" in sql
    # CDC delete řeší nativní delete_condition dbt-fabric 1.10, ne post-hook
    assert 'delete_condition="DBT_INTERNAL_SOURCE.__operation_type = \'D\'"' in sql
    assert "post_hook" not in _code_only(sql)
    assert "-- ═══ CUSTOM CODE — edit below this line ═══" in sql


def test_increment_watermark_only_inside_is_incremental():
    sql = _render_increment()
    block = _between(sql, "{% if is_incremental() %}", "{% endif %}")
    assert "WHERE log_pipeline_id > {{ get_max_log_pipeline_id() }}" in block
    # a nikde jinde – při prvním běhu se musí načíst celý raw
    assert sql.count("get_max_log_pipeline_id()") == 1


def test_increment_partitions_by_merge_key_not_pk_columns():
    # Rozdílné vstupy: pk_columns je NEUPRAVENÝ (nese valid_from), merge_key_columns
    # je write_mode-upravený. Šablona musí sáhnout po tom druhém, jinak by se dedup
    # klíč rozešel s unique_key v MERGE.
    sql = _render_increment(
        pk_columns="customer, valid_from",
        merge_key_columns="customer",
        unique_key="['customer']",
    )
    assert "PARTITION BY customer" in sql
    assert "valid_from" not in _code_only(sql)
    assert "ORDER BY __timestamp DESC, __sequence_number DESC" in sql
    assert "WHERE __rn = 1" in sql


def test_increment_delete_filter_only_on_first_run():
    sql = _render_increment()
    # 'D' řádky se filtrují JEN při prvním běhu (CREATE TABLE AS – žádný MERGE, takže
    # by delete_condition neproběhla). Inkrementálně musí projít jako signál pro DELETE.
    block = _between(sql, "{% if not is_incremental() %}", "{% endif %}")
    assert "__operation_type <> 'D'" in block
    assert sql.count("__operation_type <> 'D'") == 1


# ---------------------------------------------------------------- SCD2

def test_scd2_uses_delete_insert_and_no_delete_condition():
    sql = _render_scd2()
    assert "materialized='incremental'" in sql
    assert "incremental_strategy='delete+insert'" in sql
    assert "unique_key=['billing_document']" in sql
    # SCD2 drží historii → mazání je tombstone (is_deleted), NE fyzický delete.
    # delete_condition by tiše zahodilo historii; increment ho naopak používat MÁ.
    assert "delete_condition" not in _code_only(sql)


def test_scd2_emits_tail_columns():
    sql = _render_scd2()
    assert "CASE WHEN __operation_type = 'D' THEN CAST(1 AS BIT) ELSE CAST(0 AS BIT) END AS is_deleted" in sql
    assert "__timestamp AS valid_from" in sql
    assert "LEAD(__timestamp) OVER (" in sql
    assert "CAST('9999-12-31 23:59:59.999999' AS datetime2(6))" in sql
    assert "AS valid_to" in sql


def test_scd2_change_detection_keeps_deletes():
    sql = _render_scd2()
    # Změnový bod = první událost, změna hashe, mazání, nebo první událost po mazání.
    # Bez posledních dvou podmínek by tombstone zmizel / obnovení nezaložilo verzi.
    assert "__prev_hash IS NULL" in sql
    assert "__row_hash <> __prev_hash" in sql
    assert "OR __operation_type = 'D'" in sql
    assert "OR __prev_op = 'D'" in sql


def test_scd2_hash_covers_only_business_columns():
    sql = _render_scd2(
        business_columns=["billing_document", "customer_name"],
        scd2_hash_expr=build_scd2_hash_expr(["billing_document", "customer_name"]),
    )
    assert "HASHBYTES('SHA2_256'," in sql
    assert "ISNULL(CAST(billing_document AS VARCHAR(MAX)), CHAR(0))" in sql
    assert "+ CHAR(31) + ISNULL(CAST(customer_name AS VARCHAR(8000)), CHAR(0))" in sql
    # technické CDC sloupce se do hashe nesmí dostat – měnily by se každou událostí
    assert "CAST(__timestamp AS VARCHAR" not in sql
    assert "CAST(__operation_type AS VARCHAR" not in sql


def test_scd2_hash_first_column_is_varchar_max():
    # VARCHAR(8000) na prvním operandu by celý řetězec tiše uřízl na 8000 znacích
    # a u širokých tabulek by změny v koncových sloupcích nebyly vidět.
    expr = build_scd2_hash_expr(["a", "b", "c"])
    assert expr.startswith("ISNULL(CAST(a AS VARCHAR(MAX))")
    assert expr.count("VARCHAR(MAX)") == 1
    assert expr.count("CHAR(31)") == 2


def test_scd2_joins_ctes_never_exists():
    # Fabric Warehouse neumí odkázat na CTE zevnitř EXISTS poddotazu ("Invalid object
    # name"). Legacy proto na CTE joinuje a EXISTS používá jen proti reálným tabulkám.
    sql = _code_only(_render_scd2())
    assert "EXISTS" not in sql
    assert "INNER JOIN affected a" in sql
    assert "INNER JOIN changed_keys k" in sql


def test_scd2_affected_columns_are_prefixed():
    # Bez prefixu by se názvy klíče z `affected` křížily se sloupci cílové tabulky
    # a nekvalifikované output_columns by byly ambiguous.
    sql = _render_scd2()
    assert "billing_document AS __k_billing_document" in sql
    assert "t.billing_document = a.__k_billing_document" in sql


def test_scd2_rebuilds_chain_from_existing_only_when_incremental():
    sql = _render_scd2()
    inc = _between(sql, "{% if is_incremental() %}", "{% else %}")
    # Přestavba řetězu se opírá o už uložené verze dotčených klíčů z {{ this }}
    assert "affected AS (" in inc
    assert "FROM {{ this }} t" in inc
    assert "UNION ALL" in inc
    # při prvním buildu {{ this }} neexistuje → větev musí být prázdná
    first = _between(sql, "{% else %}", "{% endif %}")
    assert "{{ this }}" not in first
    assert "SELECT * FROM raw_new" in first


def test_scd2_prune_compares_chain_against_target():
    sql = _render_scd2()
    assert "CHECKSUM_AGG(CHECKSUM(valid_from, valid_to, is_deleted))" in sql
    assert "o.__cnt IS NULL" in sql
    assert "n.__cnt <> o.__cnt" in sql
    assert "n.__chain_hash <> o.__chain_hash" in sql


def test_scd2_dedups_repeated_events():
    # at-least-once load může tutéž událost přinést dvakrát; duplicitní 'D' by prošlo
    # změnovým filtrem a vyrobilo dvě verze se stejným valid_from
    sql = _render_scd2()
    assert "PARTITION BY billing_document, __timestamp, COALESCE(__sequence_number, 0)" in sql
    assert "__dedup_rn = 1" in sql


def test_scd2_composite_key_expands_everywhere():
    sql = _render_scd2(
        merge_key_columns="hityp, kunnr",
        merge_key_list=["hityp", "kunnr"],
        unique_key="['hityp', 'kunnr']",
    )
    # join podmínky se musí rozvinout přes VŠECHNY sloupce klíče, jinak by se
    # přestavoval/mazal špatný řetěz
    assert "t.hityp = a.__k_hityp AND t.kunnr = a.__k_kunnr" in sql
    assert "n.hityp = o.hityp AND n.kunnr = o.kunnr" in sql
    assert "c.hityp = k.hityp AND c.kunnr = k.kunnr" in sql
    assert "PARTITION BY hityp, kunnr" in sql


def test_increment_processes_all_pipeline_ids():
    # Vědomá odchylka od dbt_model_3_increment: žádný INNER JOIN na MAX(log_pipeline_id),
    # který by zahodil ingest proběhlý mezi dvěma dbt runy.
    code = _code_only(_render_increment())
    assert "raw_max" not in code
    assert "INNER JOIN" not in code.upper()


if __name__ == "__main__":
    tests = [v for k, v in sorted(globals().items()) if k.startswith("test_") and callable(v)]
    failed = 0
    for t in tests:
        try:
            t()
            print(f"  PASS  {t.__name__}")
        except AssertionError as e:
            failed += 1
            print(f"  FAIL  {t.__name__}: {e}")
    print(f"\n{len(tests) - failed}/{len(tests)} prošlo.")
    sys.exit(1 if failed else 0)
