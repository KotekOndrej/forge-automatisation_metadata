"""
Offline testy SAP S4 Bronze naming (utils.naming). Kontrolní hodnoty = reálná
DB_Config schémata s4_qs4_c_100 / s4_qs4_c_300 (screenshoty Bronze + Raw).

    .venv\\Scripts\\python.exe tests\\test_naming.py
"""
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from utils.naming import s4_bronze_table_name, pascal_to_snake


def test_bronze_table_code_list():
    # code_lists → base dostane _c; systém/klient NESE schéma, do názvu tabulky ne
    assert s4_bronze_table_name("3LT_ADDRESS", "code_lists") == "address_c"
    assert s4_bronze_table_name("3LT_BUSINESS_PARTNER", "code_lists") == "business_partner_c"
    assert s4_bronze_table_name("3LT_PRODUCT", "code_lists") == "product_c"


def test_bronze_table_fact():
    # fact_tables → bez _c, bez systém/klient postfixu
    assert s4_bronze_table_name("3LT_BILLING_DOCUMENT_HEADER", "fact_tables") == "billing_document_header"
    assert s4_bronze_table_name("3LT_PRODUCT_SALES", "fact_tables") == "product_sales"
    assert s4_bronze_table_name("3LT_SALES_ORDER_ITEM", "fact_tables") == "sales_order_item"


def test_prefix_strip_and_lowercase():
    # jiný prefix vzoru "XXX_" typu: číselný + písmena
    assert s4_bronze_table_name("12AB_FOO_BAR", "fact_tables") == "foo_bar"
    # bez prefixu (neodpovídá vzoru) → jen lowercase
    assert s4_bronze_table_name("CUSTOM_TABLE", "fact_tables") == "custom_table"


def test_pascal_to_snake_basic():
    # Karlovy referenční příklady
    assert pascal_to_snake("CustomerAccountAssignmentGroup") == "customer_account_assignment_group"
    assert pascal_to_snake("CustomerAccountGroupAAA") == "customer_account_group_aaa"
    assert pascal_to_snake("CustomerG") == "customer_g"


def test_pascal_to_snake_acronyms():
    # standardní camel→snake dělí akronym před slovem
    assert pascal_to_snake("VATRegistration") == "vat_registration"
    assert pascal_to_snake("SDDocumentCategory") == "sd_document_category"
    assert pascal_to_snake("IsEUTriangularDeal") == "is_eu_triangular_deal"
    assert pascal_to_snake("DocumentReferenceID") == "document_reference_id"
    assert pascal_to_snake("BillingDocumentUUID") == "billing_document_uuid"


def test_pascal_to_snake_digits_and_technical():
    # koncová čísla se NEoddělují
    assert pascal_to_snake("CustomerTaxClassification1") == "customer_tax_classification1"
    assert pascal_to_snake("CustomerTaxClassification9") == "customer_tax_classification9"
    # už-snake technické sloupce (bez velkých písmen) beze změny
    assert pascal_to_snake("__operation_type") == "__operation_type"
    assert pascal_to_snake("__sequence_number") == "__sequence_number"
    assert pascal_to_snake("__timestamp") == "__timestamp"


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
