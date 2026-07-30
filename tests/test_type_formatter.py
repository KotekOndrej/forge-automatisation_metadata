"""
Offline testy délkového vzorce v utils.type_formatter (bez DB/ADLS).

Kontrolní hodnoty = sap_hana_to_fabric_warehouse_types.md §8 + zpětná kompatibilita
SQL Serveru (mapping bez length_*). Spustitelné samostatně i přes pytest:

    .venv\\Scripts\\python.exe tests\\test_type_formatter.py
    .venv\\Scripts\\python.exe -m pytest tests/test_type_formatter.py
"""
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from utils.type_formatter import format_data_type, apply_type_mapping


def _row(target, use_precision=1, mult=None, off=None, cap=None, deflen=None):
    return {"target": target, "use_precision": use_precision,
            "length_multiplier": mult, "length_offset": off,
            "max_length_cap": cap, "default_length": deflen}


# Zrcadlí seed 03_DataTypeMapping_sap_bronze.sql (podmnožina)
SAP_BRONZE = {
    "nvarchar":  _row("varchar", 1, mult=4, off=0, cap=8000, deflen=1),
    "varchar":   _row("varchar", 1, mult=4, off=0, cap=8000, deflen=1),
    "char":      _row("varchar", 1, mult=4, off=0, cap=8000, deflen=1),
    "nclob":     _row("varchar(8000)", 1),          # full override
    "decimal":   _row("decimal", 1),                # zachovat precision/scale
    "timestamp": _row("datetime2(6)", 1),           # full override
    "tinyint":   _row("smallint", 0),
    "bigint":    _row("bigint", 0),
    "boolean":   _row("bit", 0),
    "varbinary": _row("varchar", 1, mult=2, off=4, cap=8000, deflen=16),
}

# Zrcadlí existující SQL Server mapping (bez length_* → beze změny jednotek)
SQLSERVER = {
    "nvarchar": _row("varchar", 1),
    "decimal":  _row("decimal", 1),
    "int":      _row("bigint", 0),
    "text":     _row("varchar(max)", 1),            # full override
}


def _bronze(raw, max_length=None, precision=None, scale=None):
    """End-to-end: format_data_type → apply_type_mapping(sap bronze)."""
    formatted = format_data_type(raw, max_length, precision, scale)
    return apply_type_mapping(formatted, raw, SAP_BRONZE, max_length)


# ---- SAP bronze: délkový vzorec (warehouse doc §8) -------------------
def test_nvarchar_multiplied():
    assert _bronze("nvarchar", 10) == "varchar(40)"
    assert _bronze("nvarchar", 80) == "varchar(320)"
    assert _bronze("nvarchar", 81) == "varchar(324)"

def test_nvarchar_cap():
    assert _bronze("nvarchar", 2000) == "varchar(8000)"     # 2000*4 = 8000 (přesně strop)
    assert _bronze("nvarchar", 2500) == "varchar(8000)"     # 2500*4 = 10000 → cap 8000

def test_varbinary_hex_expansion():
    assert _bronze("varbinary", 16) == "varchar(36)"        # 16*2+4
    assert _bronze("varbinary", None) == "varchar(36)"      # default_length 16 → 16*2+4

def test_full_override_and_no_precision_types():
    assert _bronze("timestamp") == "datetime2(6)"
    assert _bronze("nclob") == "varchar(8000)"
    assert _bronze("tinyint") == "smallint"
    assert _bronze("bigint") == "bigint"
    assert _bronze("boolean") == "bit"

def test_decimal_preserves_precision_scale():
    assert _bronze("decimal", None, 15, 3) == "decimal(15,3)"
    assert _bronze("decimal", None, 20, None) == "decimal(20)"

def test_nvarchar_max_negative_length():
    # length -1 (nvarchar(max)) → strop cap
    assert apply_type_mapping("nvarchar(max)", "nvarchar", SAP_BRONZE, -1) == "varchar(8000)"


# ---- Zpětná kompatibilita: SQL Server mapping (bez length_*) ---------
def test_sqlserver_units_unchanged():
    # nvarchar(250) → varchar(250) (žádný multiplikátor)
    f = format_data_type("nvarchar", 250, None, None)
    assert apply_type_mapping(f, "nvarchar", SQLSERVER, 250) == "varchar(250)"

def test_sqlserver_use_precision_zero():
    f = format_data_type("int", None, 10, 0)
    assert apply_type_mapping(f, "int", SQLSERVER, None) == "bigint"

def test_sqlserver_full_override():
    assert apply_type_mapping("text", "text", SQLSERVER) == "varchar(max)"

def test_unmapped_type_passthrough():
    assert apply_type_mapping("geography", "geography", SAP_BRONZE) == "geography"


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
        except Exception as e:
            failed += 1
            print(f"  ERROR {t.__name__}: {type(e).__name__}: {e}")
    print(f"\n{len(tests) - failed}/{len(tests)} prošlo.")
    sys.exit(1 if failed else 0)
