# ============================================================
# Bronze naming konvence – jediný zdroj pravdy.
# Silver/gold budou mít vlastní konvence (vlastní helpery).
# ============================================================
import re
from pathlib import Path

# Default vzor Datasphere prefixu k uříznutí: číslice + písmena + '_' (např. '3LT_').
# Lze přebít přes connection_json.source_prefix_pattern.
S4_DEFAULT_PREFIX_PATTERN = r"^\d+[A-Za-z]+_"
_S4_CODE_LIST_FOLDER = "code_lists"


def bronze_model_name(target_table: str, db: str, schema: str) -> str:
    """
    Jméno bronze staging modelu: stg_{target_table}_{db}_{schema} (vše lowercase).
    Sdílí DbtModelGenerator, DbtContractGenerator i DbtBronzeSelectorsGenerator –
    selektory model neevidují, odvozují ho z metadat právě touto konvencí.
    """
    return f"stg_{target_table}_{db}_{schema}".lower()


def bronze_target_schema(short_name: str, db: str, schema: str) -> str:
    """
    Cílové schéma na bronze: {source_short}_{db}_{schema} (lowercase).
    Zapisuje ho ObjectGenerator do def.ObjectDefinitions.target_schema_name,
    DbtSourceGenerator z něj skládá jméno dbt source (lh_raw_{target_schema}).
    """
    return f"{short_name}_{db}_{schema}".lower()


def staging_bronze_dir(output_path, source_short: str, db: str, schema: str) -> Path:
    """
    Adresář bronze staging artefaktů (modely, contracty, _sources.yml):
        {output_path}/models/staging_bronze/{source_short}/{db}/{schema}
    """
    return Path(output_path) / "models" / "staging_bronze" / source_short / db / schema


# ------------------------------------------------------------
# SAP S4 / Datasphere Bronze naming.
# Scope je METADATA-DRIVEN (jako DW/API): --database = SAP systém (qs4),
# --schema = klient (c_300). Bronze SCHÉMA proto vypadne z GENERICKÉHO
# bronze_target_schema ({short}_{db}_{schema} = s4_qs4_c_300) – žádné S4
# special-casing. S4-specifické je jen pojmenování TABULKY (strip Datasphere
# prefixu 3LT_) a odvození ADLS blob cesty v konektoru.
# Raw (LH_Raw) i Bronze mají stejné schéma+tabulku (s4_qs4_c_300.billing_document_header),
# rozdíl DB (LH_Raw vs DW_Bronze) řeší dbt source/target. Originál 3LT_ drží
# source_table_name. stg_ prefix přidává bronze_model_name na úrovni dbt modelu.
# ------------------------------------------------------------
def s4_bronze_table_name(raw: str, folder: str,
                         prefix_pattern: str = S4_DEFAULT_PREFIX_PATTERN) -> str:
    """
    '3LT_ADDRESS', 'code_lists'  → 'address_c'
    '3LT_BILLING_DOCUMENT_HEADER', 'fact_tables' → 'billing_document_header'

    Systém/klient NESE schéma (s4_{db}_{schema}), do názvu tabulky se NEpropisuje.
    `_c` u code_lists odlišuje číselník od fact tabulky stejného base názvu ve
    stejném schématu. Originál drží source_table_name.
    """
    base = re.sub(prefix_pattern, "", raw).lower()
    if folder == _S4_CODE_LIST_FOLDER:
        base += "_c"
    return base


# Standardní camelCase/PascalCase → snake_case (dělí i akronymy před slovem):
#   CustomerAccountAssignmentGroup → customer_account_assignment_group
#   VATRegistration → vat_registration;  DocumentReferenceID → document_reference_id
#   IsEUTriangularDeal → is_eu_triangular_deal;  CustomerG → customer_g
# Koncová čísla se NEoddělují (Classification1 → classification1). Už-snake technické
# sloupce (__timestamp) bez velkých písmen projdou beze změny.
_CAMEL_ACRONYM_WORD = re.compile(r"(.)([A-Z][a-z]+)")
_CAMEL_LOWER_UPPER  = re.compile(r"([a-z0-9])([A-Z])")


def pascal_to_snake(name: str) -> str:
    """PascalCase názvy sloupců SAP S4 (z Datasphere JSON) → snake_case."""
    s = _CAMEL_ACRONYM_WORD.sub(r"\1_\2", name)
    s = _CAMEL_LOWER_UPPER.sub(r"\1_\2", s)
    return s.lower()
