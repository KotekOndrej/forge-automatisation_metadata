"""Offline render testy dbt_contract.yml.j2 – hlavně SCD2 varianta (bez DB).

    .venv\\Scripts\\python.exe tests\\test_dbt_contract_template.py
"""
import os
import sys

import yaml
from jinja2 import Environment, FileSystemLoader

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

TEMPLATES = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "templates")

COLUMNS = [
    {"name": "customer", "data_type": "varchar(40)",
     "constraints": ["not_null", "primary_key"], "description": ""},
    {"name": "company_code", "data_type": "varchar(16)",
     "constraints": ["not_null", "primary_key"], "description": ""},
    {"name": "customer_name", "data_type": "varchar(320)", "constraints": [], "description": ""},
    {"name": "__operation_type", "data_type": "varchar(4)", "constraints": [], "description": ""},
]


def _render(scd2):
    env = Environment(loader=FileSystemLoader(TEMPLATES), trim_blocks=True, lstrip_blocks=True)
    return env.get_template("dbt_contract.yml.j2").render(
        model_name="stg_customer_company_c_qs4_c_300", columns=COLUMNS, scd2=scd2)


def _doc(scd2):
    return yaml.safe_load(_render(scd2))["models"][0]


def test_non_scd2_has_no_tail_columns():
    names = [c["name"] for c in _doc(False)["columns"]]
    assert names[-1] == "log_pipeline_id"
    for c in ("is_deleted", "valid_from", "valid_to"):
        assert c not in names


def test_scd2_declares_tail_columns_in_fixed_order():
    names = [c["name"] for c in _doc(True)["columns"]]
    # konvence týmu (shodná s legacy SCD2_TAIL_COLUMNS): SCD2 sloupce na ÚPLNÝ konec
    # a v tomhle pořadí; log_pipeline_id ještě před nimi
    assert names[-4:] == ["log_pipeline_id", "is_deleted", "valid_from", "valid_to"]


def test_scd2_tail_types_and_nullability():
    cols = {c["name"]: c for c in _doc(True)["columns"]}
    assert cols["is_deleted"]["data_type"] == "bit"
    assert cols["valid_from"]["data_type"] == "datetime2(6)"
    assert cols["valid_to"]["data_type"] == "datetime2(6)"
    for c in ("is_deleted", "valid_from", "valid_to"):
        assert {"type": "not_null"} in cols[c]["constraints"]


def test_scd2_primary_key_includes_valid_from():
    # SCD2 tabulka drží víc verzí téhož přirozeného klíče → klíčem řádku je až
    # (přirozený klíč, valid_from). Bez valid_from by constraint tvrdil něco nepravdivého.
    pk = [c for c in _doc(True)["constraints"] if c["type"] == "primary_key"][0]
    assert pk["columns"] == ["customer", "company_code", "valid_from"]


def test_non_scd2_primary_key_is_natural_only():
    pk = [c for c in _doc(False)["constraints"] if c["type"] == "primary_key"][0]
    assert pk["columns"] == ["customer", "company_code"]


def test_contract_stays_enforced():
    # Na enforced smlouvě stojí celý důvod, proč contract generátor musí o SCD2 vědět.
    for scd2 in (True, False):
        assert _doc(scd2)["config"]["contract"]["enforced"] is True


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
