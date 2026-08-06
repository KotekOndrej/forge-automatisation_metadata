"""Offline testy popisu selektoru v selectors.yml (bez DB).

    .venv\\Scripts\\python.exe tests\\test_selectors_description.py
"""
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from generators.dbt.selectors_generator import build_selector_description as popis


def test_label_i_kod():
    # Jádro opravy. Původní f"{label} ({code})".strip(" ()") ukousl koncovou
    # závorku, protože strip bere znaky z OBOU konců – selectors.yml pak nesl
    # 'qs4_c_300 (S7_QS4_C_300' u všech bucketů s vyplněným kódem.
    assert popis("qs4_c_300", "S7_QS4_C_300") == "qs4_c_300 (S7_QS4_C_300)"
    assert popis("DEFAULT", "DEFAULT") == "DEFAULT (DEFAULT)"


def test_jen_label():
    # Buckety bez kódu (v BucketInfo dnes např. Datasphere_S4_Stage) – žádné
    # prázdné závorky navíc.
    assert popis("Datasphere_S4_Stage", None) == "Datasphere_S4_Stage"
    assert popis("Testing bucket", "") == "Testing bucket"


def test_jen_kod():
    # Opačná hrana: kód bez labelu. Kvůli tomuhle případu tam strip původně byl.
    assert popis(None, "S3_L01_STAGE") == "S3_L01_STAGE"
    assert popis("", "S3_L01_STAGE") == "S3_L01_STAGE"


def test_nic():
    assert popis(None, None) == ""
    assert popis("", "") == ""


def test_orezava_bile_znaky():
    # Mezera v metadatech nesmí vyrobit ' (KOD)' ani 'label ()'.
    assert popis("  qs4_c_300  ", "  S7  ") == "qs4_c_300 (S7)"
    assert popis("   ", "S7") == "S7"
    assert popis("qs4", "   ") == "qs4"


def test_zavorky_v_hodnotach_prezijou():
    # Hodnota, ktera sama konci zavorkou, se nesmi orezat – presne to delal strip.
    assert popis("Sales (EU)", "CODE") == "Sales (EU) (CODE)"
    assert popis("Sales (EU)", None) == "Sales (EU)"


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
