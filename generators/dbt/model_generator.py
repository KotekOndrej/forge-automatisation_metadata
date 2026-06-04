from pathlib import Path
from jinja2 import Environment, FileSystemLoader, TemplateNotFound

from generators.base import BaseDbtGenerator

TEMPLATES_DIR    = Path(__file__).parent.parent.parent / "templates"
CUSTOM_SEPARATOR = "-- ═══ CUSTOM CODE — edit below this line ═══"

# log_pipeline_id přidává ingest pipeline do LH_Raw, NENÍ v def.ColumnDefinitions.
# Generátor ho připojuje ručně jako poslední sloupec. V raw je string – necháváme
# string i v bronze (passthrough), pro číselné porovnání se castuje na INT v šabloně.
LOG_PIPELINE_ID = "log_pipeline_id"

# Odsazení pokračovacích řádků v SELECT (zarovnání pod první sloupec)
_COL_INDENT = "        "


class DbtModelGenerator(BaseDbtGenerator):
    """
    Generuje stg_*.sql modely pro fabric-dbt-bronze.

    Šablona se hledá strict podle (source_id, write_mode):
        templates/dbt_model_{source_id}_{write_mode}.sql.j2

    source_id (= source_definitions_id) je unifikovaný klíč zdroje – stejný,
    co se zadává přes --source-id a co generátory používají pro metadata.

    Žádný fallback – každý zdroj má mít explicitní šablony pro každý mode.
    Pokud šablona neexistuje, vyhodí FileNotFoundError.

    Příklady (source_id 3 = DWH on-prem, 5 = Nielsen, 7 = S4HANA):
        dbt_model_3_full.sql.j2            (DWH on-prem, full table)
        dbt_model_3_increment.sql.j2       (DWH on-prem, incremental + merge)
        dbt_model_5_full.sql.j2            (Nielsen, full)
        dbt_model_7_increment.sql.j2       (S4HANA, incremental)

    Šablony používají vlastní oddělovače (<< >> a <% %>), aby dbt Jinja2
    ({{ }} a {% %}) prošlo jako literál beze změny.

    Do šablony se předává obj_dict jako `obj` – díky tomu lze v šabloně
    odkazovat na libovolné pole z ObjectDefinitions (increment_col, a v
    budoucnu bucket_by, partition_by, cluster_by …) bez úprav generátoru.

    Struktura souboru:
      - Auto-generated zone (CTE definice atd.)        – přepisuje se každým spuštěním
      - Separator CUSTOM_SEPARATOR (řádek se '═══')    – přichází ze šablony
      - Custom zone (SELECT * FROM source apod.)       – zachovává se při regeneraci

    Při prvním generování se použije initial custom kód ze šablony
    (typicky 'SELECT * FROM source' jako startovací bod).
    Při regeneraci se custom kód z existujícího souboru ZACHOVÁ.

    Struktura výstupu:
        {output_path}/models/staging_bronze/{source_short}/{database}/{schema}/
            stg_{entity}_{database}_{schema}.sql
    """

    @property
    def output_filename(self) -> str:
        return "stg_*.sql"

    def generate(self) -> dict:
        env     = _make_jinja_env()
        results = {}

        for obj_name in self.object_list:
            try:
                obj_dict, cols_df = self._load_metadata(obj_name)
            except ValueError as e:
                print(f"  ⚠  {e}")
                results[obj_name] = {"status": "skipped", "reason": str(e)}
                continue

            source_id     = self.source_def["source_definitions_id"]
            source_short  = self.source_def["short_name"].lower()
            db            = self.database_name.lower()
            schema        = self.schema_name.lower()
            table         = obj_dict["target_table_name"].lower()
            model_name    = f"stg_{table}_{db}_{schema}"
            target_schema = obj_dict["target_schema_name"]
            source_name   = f"lh_raw_{target_schema}"
            # target_table_name (lowercased) – sedí na Lakehouse tabulku v LH_Raw.
            # source_table_name nese původní case ze zdrojové DB a může se s LH rozcházet.
            table_name    = obj_dict["target_table_name"]
            write_mode    = obj_dict.get("write_mode") or "full"

            # dbt materializace ≠ ingest write_mode.
            # 'view' objekty mají write_mode='increment' (kvůli ingestu), ale v dbt musí být
            # materialized='table' (views nemají PK pro MERGE). Override pro template lookup.
            # object_type je v def.ObjectDefinitions snake_case ('view' / 'base_table').
            obj_type             = (obj_dict.get("object_type") or "").lower()
            dbt_template_mode    = "full" if obj_type == "view" else write_mode

            if cols_df.empty or "is_primary_key" not in cols_df.columns:
                print(f"  ⚠  {obj_name} nemá záznamy v ColumnDefinitions – spusť nejdřív metadata generátor.")
                results[obj_name] = {"status": "skipped", "reason": "žádné sloupce v ColumnDefinitions"}
                continue

            # Explicitní seznam sloupců.
            # Fabric Lakehouse SQL endpoint je case-sensitive a ingest sloupce lowercasuje
            # (Entity_Id z on-prem → entity_id v LH_Raw). V SELECT FROM raw používáme
            # default_column_name (lowercase verze source_column_name) pro [bracketed] název.
            # Alias se generuje VŽDY (i když raw_col == effective) – defensive style,
            # explicitní lowercase output bez ohledu na případnou case anomálii ve zdroji.
            source_exprs = []
            for _, col in cols_df.iterrows():
                raw_col   = col["default_column_name"]                  # co je v LH_Raw (lowercase)
                effective = col["custom_column_name"] or raw_col        # co jde do bronze
                source_exprs.append(f"[{raw_col}] AS {effective}")
            # log_pipeline_id přidán ručně jako poslední (není v ColumnDefinitions), passthrough z raw.
            source_exprs.append(f"{LOG_PIPELINE_ID} AS {LOG_PIPELINE_ID}")
            source_columns = (",\n" + _COL_INDENT).join(source_exprs)

            # PK sloupce → unique_key pro merge.
            # MUSÍ být list (i pro 1 sloupec), jinak dbt composite key rozbije ON klauzuli v MERGE.
            pk_rows    = cols_df[cols_df["is_primary_key"].astype(bool)]
            pk_cols    = [r["custom_column_name"] or r["default_column_name"] for _, r in pk_rows.iterrows()]
            unique_key = "[" + ", ".join(f"'{c}'" for c in pk_cols) + "]" if pk_cols else None

            output_dir  = Path(self.output_path) / "models" / "staging_bronze" / source_short / db / schema
            output_dir.mkdir(parents=True, exist_ok=True)
            output_file = output_dir / f"{model_name}.sql"

            template      = _get_template(env, source_id, dbt_template_mode)
            rendered_full = template.render(
                source_name    = source_name,
                table_name     = table_name,
                write_mode     = write_mode,
                unique_key     = unique_key,
                source_columns = source_columns,
                obj            = obj_dict,          # forward-compat: bucket_by, partition_by, cluster_by, …
            )
            content, custom_preserved = _merge_with_existing(rendered_full, output_file)
            output_file.write_text(content, encoding="utf-8")

            results[obj_name] = {
                "status":         "generated",
                "model_name":     model_name,
                "path":           str(output_file),
                "write_mode":     write_mode,           # ingest write_mode z def
                "dbt_mode":       dbt_template_mode,    # mode použitý pro template (override pro VIEW)
                "obj_type":       obj_type,
                "custom_saved":   custom_preserved,
            }

        return results

    def post_generate(self, results: dict):
        for obj_name, info in results.items():
            if info["status"] == "skipped":
                print(f"  ⚠  {obj_name} přeskočen: {info['reason']}")
            else:
                materialization = "incremental" if info["dbt_mode"] == "increment" else "table"
                mode_glyph      = "↑" if materialization == "incremental" else "⊞"
                # view override: write_mode='increment' v def, ale dbt mode='full' (table)
                if info["obj_type"] == "view" and info["write_mode"] == "increment":
                    note = " [view – ingest=increment, dbt=table]"
                else:
                    note = ""
                custom_label = " [custom code zachován]" if info["custom_saved"] else ""
                print(f"  ✓ {info['model_name']}  {mode_glyph} {materialization}{note}{custom_label}")
                print(f"     → {info['path']}")


# ────────────────────────────────────────────────────────────
# Pomocné funkce
# ────────────────────────────────────────────────────────────

def _make_jinja_env() -> Environment:
    """
    Jinja2 Environment s vlastními oddělovači.
    << >> pro proměnné, <% %> pro bloky → dbt {{ }} a {% %} projdou jako literál.
    """
    return Environment(
        loader               = FileSystemLoader(str(TEMPLATES_DIR)),
        variable_start_string = "<<",
        variable_end_string   = ">>",
        block_start_string    = "<%",
        block_end_string      = "%>",
        trim_blocks           = True,
        lstrip_blocks         = True,
        keep_trailing_newline = False,
    )


def _get_template(env: Environment, source_id, write_mode: str):
    """
    Strict lookup: dbt_model_{source_id}_{write_mode}.sql.j2.
    Žádný fallback – každý zdroj musí mít explicitní šablonu pro daný mode.
    """
    template_name = f"dbt_model_{source_id}_{write_mode}.sql.j2"
    try:
        return env.get_template(template_name)
    except TemplateNotFound:
        raise FileNotFoundError(
            f"Šablona '{template_name}' nenalezena v {TEMPLATES_DIR}. "
            f"Vytvoř ji pro daný source_id ({source_id}) a write_mode ({write_mode})."
        )


def _merge_with_existing(rendered: str, output_file: Path) -> tuple[str, bool]:
    """
    Sloučí čerstvě renderovanou šablonu s existujícím souborem.

    - Šablona MUSÍ obsahovat CUSTOM_SEPARATOR (s initial custom kódem za ním)
    - Pokud soubor existuje a má separator → custom část se převezme ze souboru
    - Jinak → použije se initial custom z šablony

    Vrací (výsledný_obsah, byl_zachován_existující_custom_kód).
    """
    if CUSTOM_SEPARATOR not in rendered:
        raise ValueError(f"Šablona neobsahuje povinný separator: {CUSTOM_SEPARATOR!r}")

    auto_section, initial_custom = rendered.split(CUSTOM_SEPARATOR, 1)

    custom_preserved = False
    custom_code      = initial_custom
    if output_file.exists():
        existing = output_file.read_text(encoding="utf-8")
        if CUSTOM_SEPARATOR in existing:
            custom_code      = existing.split(CUSTOM_SEPARATOR, 1)[1]
            custom_preserved = True

    return auto_section + CUSTOM_SEPARATOR + custom_code, custom_preserved
