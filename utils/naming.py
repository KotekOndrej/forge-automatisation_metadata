# ============================================================
# Bronze naming konvence – jediný zdroj pravdy.
# Silver/gold budou mít vlastní konvence (vlastní helpery).
# ============================================================
from pathlib import Path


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
