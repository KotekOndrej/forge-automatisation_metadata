"""Offline testy pro build_column_parts + raw_source_table_name (bez DB).

    .venv\\Scripts\\python.exe tests\\test_model_columns.py
"""
import os
import sys

import pandas as pd

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from generators.dbt.model_generator import build_column_parts
from generators.base import raw_source_table_name


def _cols():
    # 2 business + 1 CDC sloupec; PK = BillingDocument
    return pd.DataFrame([
        {"source_column_name": "BillingDocument", "default_column_name": "billing_document",
         "custom_column_name": None, "default_data_type": "varchar(40)", "custom_data_type": None,
         "default_is_primary_key": 1, "custom_is_primary_key": None},
        {"source_column_name": "AccountingExchangeRate", "default_column_name": "accounting_exchange_rate",
         "custom_column_name": None, "default_data_type": "decimal(9,5)", "custom_data_type": None,
         "default_is_primary_key": 0, "custom_is_primary_key": None},
        {"source_column_name": "__operation_type", "default_column_name": "__operation_type",
         "custom_column_name": None, "default_data_type": "varchar(4)", "custom_data_type": None,
         "default_is_primary_key": 0, "custom_is_primary_key": None},
    ])


def test_adls_reads_pascalcase_raw_alias_snake():
    parts = build_column_parts(_cols(), is_adls=True)
    # string sloupec: CAST z PascalCase source názvu na bronze typ, alias snake
    assert "CAST([BillingDocument] AS varchar(40)) AS billing_document" in parts["source_columns"]
    assert "CAST([__operation_type] AS varchar(4)) AS __operation_type" in parts["source_columns"]
    # decimal: bez CAST (není varchar), čte z PascalCase, alias snake
    assert "[AccountingExchangeRate] AS accounting_exchange_rate" in parts["source_columns"]
    assert parts["pk_columns"] == "billing_document"
    assert parts["output_columns"].endswith("log_pipeline_id")
    assert "billing_document" in parts["output_columns"]


def test_sqlsource_reads_snake_raw():
    parts = build_column_parts(_cols(), is_adls=False)
    # SQL zdroj čte z default_column_name (snake) – žádné PascalCase
    assert "CAST([billing_document] AS varchar(40)) AS billing_document" in parts["source_columns"]
    assert "[BillingDocument]" not in parts["source_columns"]


def test_custom_override_wins():
    # custom_column_name/custom_data_type mají přednost před default_* (i když
    # default_is_primary_key=1 a custom_is_primary_key=None → efektivní PK platí).
    df = pd.DataFrame([
        {"source_column_name": "BillingDocument", "default_column_name": "billing_document",
         "custom_column_name": "biz_key", "default_data_type": "varchar(40)",
         "custom_data_type": "varchar(10)",
         "default_is_primary_key": 1, "custom_is_primary_key": None},
    ])
    parts = build_column_parts(df, is_adls=True)
    assert "CAST([BillingDocument] AS varchar(10)) AS biz_key" in parts["source_columns"]
    assert parts["pk_columns"] == "biz_key"


def test_raw_source_table_name():
    assert raw_source_table_name(
        {"source_table_name": "3LT_ADDRESS", "target_table_name": "address"}, True) == "3LT_ADDRESS"
    assert raw_source_table_name(
        {"source_table_name": "cust_v", "target_table_name": "cust_v"}, False) == "cust_v"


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
