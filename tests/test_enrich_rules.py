"""Offline testy rozhodovacích pravidel enrich generátoru (bez DB).

    .venv\\Scripts\\python.exe tests\\test_enrich_rules.py
"""
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from generators.metadata.enrich_generator import MetadataEnrichGenerator

ADLS = {"source_definitions_id": 7, "source_name": "S4", "short_name": "s4",
        "format_type": "ADLS2", "is_lowercase": 1}
SQL = {"source_definitions_id": 3, "source_name": "DWHPROD", "short_name": "dwh",
       "format_type": "SQL", "is_lowercase": 1}


def _gen(source_def, forced=None):
    return MetadataEnrichGenerator(
        source_def=source_def, object_list=[], database_name="db", schema_name="sch",
        interactive=False, forced_write_mode=forced,
    )


def test_adls_is_folder_driven():
    # U zdroje řízeného složkami se watermark neurčuje sloupcem ze zdroje – ingest
    # vybírá soubory podle struktury složek a dbt filtruje přes log_pipeline_id.
    assert _gen(ADLS)._folder_driven is True


def test_sql_source_is_not_folder_driven():
    # SQL zdroj se na zdroj dotazuje, takže increment_col je pro něj relevantní
    # a chybějící hodnota je legitimní nález.
    assert _gen(SQL)._folder_driven is False


def test_increment_not_reported_missing_for_folder_driven():
    # Jádro opravy: `increment_col IS NULL` u ADLS NENÍ nález. Bez tohohle by hláška
    # "chybí increment pravidlo" vyskakovala na každém S4 objektu navždy a radila
    # write_mode='increment' s increment_col, což ten zdroj vůbec nepoužívá.
    assert _gen(ADLS)._increment_missing(None) is False
    assert _gen(SQL)._increment_missing(None) is True
    # vyplněná hodnota není nález nikde
    assert _gen(ADLS)._increment_missing("__timestamp") is False
    assert _gen(SQL)._increment_missing("valid_from") is False


def test_forced_write_mode_is_stored():
    assert _gen(ADLS, forced="increment_scd2").forced_write_mode == "increment_scd2"
    assert _gen(ADLS).forced_write_mode is None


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
