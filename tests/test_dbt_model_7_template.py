"""Offline render testy šablony dbt_model_7_full.sql.j2 (bez DB).

    .venv\\Scripts\\python.exe tests\\test_dbt_model_7_template.py
"""
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from generators.dbt.model_generator import _make_jinja_env

SAMPLE = dict(
    source_name="lh_raw_s4_qs4_c_300",
    table_name="3LT_BILLING_DOCUMENT_HEADER",
    source_columns="CAST([BillingDocument] AS varchar(40)) AS billing_document,\n"
                   "        [__operation_type] AS __operation_type",
    pk_columns="billing_document",
    output_columns="billing_document,\n        __operation_type,\n        log_pipeline_id",
)


def _render(**overrides):
    params = dict(SAMPLE)
    params.update(overrides)
    env = _make_jinja_env()
    return env.get_template("dbt_model_7_full.sql.j2").render(**params)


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
