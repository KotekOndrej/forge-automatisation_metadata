from pathlib import Path
from jinja2 import Environment, FileSystemLoader, TemplateNotFound

from generators.base import BaseDbtGenerator, effective_is_primary_key, raw_source_table_name
from fabric.source_definition import is_adls
from utils.naming import bronze_model_name, staging_bronze_dir

TEMPLATES_DIR    = Path(__file__).parent.parent.parent / "templates"
CUSTOM_SEPARATOR = "-- ═══ CUSTOM CODE — edit below this line ═══"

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

    write_mode nabývá hodnot z config.WRITE_MODES (full/increment/increment_scd2/…);
    nový mode = jen nová šablona dbt_model_{source_id}_{mode}.sql.j2, generátor
    se nemění. Non-full mode vyžaduje efektivní PK
    (COALESCE(custom_is_primary_key, default_is_primary_key)) pro unique_key
    MERGE – bez něj se objekt downgraduje na 'full' šablonu s warningem.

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

            # active_flag=0 v def.ObjectDefinitions → objekt je v metadatech, ale do dbt
            # se s ním nepočítá (model se negeneruje, selektory ho ignorují, ingest ho
            # skipuje vlastní logikou). Záznam v ObjectDefinitions a ColumnDefinitions
            # zůstává — slouží jako historie/dokumentace.
            if not int(obj_dict.get("active_flag") or 0):
                msg = "active_flag=0 v ObjectDefinitions"
                print(f"  ⚠  {obj_name}: {msg}")
                results[obj_name] = {"status": "skipped", "reason": msg}
                continue

            source_id     = self.source_def["source_definitions_id"]
            source_short  = self.source_def["short_name"].lower()
            db            = self.database_name.lower()
            schema        = self.schema_name.lower()
            model_name    = bronze_model_name(obj_dict["target_table_name"], db, schema)
            target_schema = obj_dict["target_schema_name"]
            source_name   = f"lh_raw_{target_schema}"
            adls          = is_adls(self.source_def)
            # LH_Raw tabulka, ze které model čte: ADLS = raw 3LT_ (as-on-source), jinak target.
            table_name    = raw_source_table_name(obj_dict, adls)
            write_mode    = obj_dict.get("write_mode") or "full"
            obj_type      = (obj_dict.get("object_type") or "").lower()   # jen pro report

            if cols_df.empty or "default_is_primary_key" not in cols_df.columns:
                print(f"  ⚠  {obj_name} nemá záznamy v ColumnDefinitions – spusť nejdřív metadata generátor.")
                results[obj_name] = {"status": "skipped", "reason": "žádné sloupce v ColumnDefinitions"}
                continue

            # Efektivní PK = COALESCE(custom_is_primary_key, default_is_primary_key).
            # custom doplňuje uživatel/enrich (typicky u views, kde INFORMATION_SCHEMA
            # PK constrainty nemá) a přežívá metadata re-runy.
            pk_cols = [
                col["custom_column_name"] or col["default_column_name"]
                for _, col in cols_df.iterrows()
                if effective_is_primary_key(col.get("custom_is_primary_key"),
                                            col.get("default_is_primary_key"))
            ]

            # write_mode-specifická úprava MERGE klíče (SCD2 sloupce):
            if write_mode == "increment":
                # Ingest přináší jen aktuální záznamy (valid_to = '2999-12-31').
                # Bronze nikdy neobsahuje historii → MERGE klíč = přirozený klíč
                # bez obou SCD2 sloupců.
                pk_cols = [c for c in pk_cols if c.lower() not in ("valid_from", "valid_to")]
            elif write_mode == "increment_scd2":
                # Ingest přináší nové i uzavřené verze (valid_from > X OR valid_to > X).
                # Bronze uchovává historii → MERGE klíč = přirozený klíč + valid_from;
                # valid_to se vylučuje, protože se při zavírání verze aktualizuje.
                # Bez přirozeného klíče se valid_from nepřidává – prázdné pk_cols
                # spadnou níž do downgrade na full (MERGE jen přes valid_from by kolidoval).
                pk_cols = [c for c in pk_cols if c.lower() != "valid_to"]
                if pk_cols and not any(c.lower() == "valid_from" for c in pk_cols):
                    vf_col = next(
                        (r["custom_column_name"] or r["default_column_name"]
                         for _, r in cols_df.iterrows()
                         if (r["custom_column_name"] or r["default_column_name"]).lower() == "valid_from"),
                        None,
                    )
                    if vf_col:
                        pk_cols.append(vf_col)

            # dbt template mode: write_mode přímo, POKUD existuje efektivní PK
            # (MERGE ho potřebuje pro unique_key). Bez PK → downgrade na 'full',
            # takže se nikdy nevyrenderuje unique_key=None. Žádný view-specific
            # override: view s doplněným PK legitimně dostane increment šablonu,
            # view bez PK spadne sem stejně jako dřív.
            downgraded        = write_mode != "full" and not pk_cols
            dbt_template_mode = "full" if downgraded else write_mode
            if downgraded:
                print(f"  ⚠  {obj_name}: write_mode='{write_mode}' bez efektivního PK → "
                      f"dbt full/table. Doplň PK přes --generators enrich.")

            # Explicitní seznam sloupců.
            # Fabric Lakehouse SQL endpoint je case-sensitive a ingest sloupce lowercasuje
            # (Entity_Id z on-prem → entity_id v LH_Raw). V SELECT FROM raw používáme
            # default_column_name (lowercase verze source_column_name) pro [bracketed] název.
            # Alias se generuje VŽDY (i když raw_col == effective) – defensive style,
            # explicitní lowercase output bez ohledu na případnou case anomálii ve zdroji.
            #
            # CAST string sloupců: Lakehouse skladuje VŠECHNY string sloupce jako varchar(8000)
            # bez ohledu na deklarovanou délku. Bronze contract má přesné typy (varchar(N)).
            # Warehouse odmítá implicit conversion varchar(8000) → varchar(N) ("String or binary
            # data would be truncated"). Řešení: explicit CAST v SELECT. Pro non-string typy
            # CAST není potřeba.
            #
            # Cílový typ = effective bronze typ (COALESCE custom_data_type, default_data_type).
            # default_data_type UŽ JE přemapovaný (apply_type_mapping běží v ColumnGeneratoru),
            # takže ho tady NEmapujeme znovu — u zdrojů s multiplikátorem délky (SAP HANA) by
            # druhá aplikace délku vynásobila podruhé (varchar(40) → varchar(160)/varchar(4)) a
            # rozešla se s contractem, který používá týž effective typ. Zastaralý default_data_type
            # (mapping přidán později) se opraví re-runem metadat (update mód), ne emit-time záplatou.
            # log_pipeline_id se NEpřidává v generátoru — patří do per-source šablony
            # (universal pattern pro LH_Raw, ale lokální v load logice té šablony).
            parts          = build_column_parts(cols_df, adls, indent=_COL_INDENT)
            if adls and not parts["pk_columns"]:
                print(f"  ⚠  {obj_name}: ADLS objekt bez efektivního PK → bronze model bez dedup "
                      f"(jen filtr delete). Zkontroluj PK v ColumnDefinitions.")
            source_columns = parts["source_columns"]

            # Efektivní PK sloupce → unique_key pro merge.
            # MUSÍ být list (i pro 1 sloupec), jinak dbt composite key rozbije ON klauzuli v MERGE.
            # Při downgrade zůstane None – full šablona unique_key nereferencuje.
            unique_key = "[" + ", ".join(f"'{c}'" for c in pk_cols) + "]" if pk_cols else None

            output_dir  = staging_bronze_dir(self.output_path, source_short, db, schema)
            output_dir.mkdir(parents=True, exist_ok=True)
            output_file = output_dir / f"{model_name}.sql"

            template      = _get_template(env, source_id, dbt_template_mode)
            rendered_full = template.render(
                source_name    = source_name,
                table_name     = table_name,
                write_mode     = write_mode,
                unique_key     = unique_key,
                source_columns = source_columns,
                pk_columns     = parts["pk_columns"],
                output_columns = parts["output_columns"],
                obj            = obj_dict,          # forward-compat: bucket_by, partition_by, cluster_by, …
            )
            content, custom_preserved = _merge_with_existing(rendered_full, output_file)
            output_file.write_text(content, encoding="utf-8")

            results[obj_name] = {
                "status":         "generated",
                "model_name":     model_name,
                "path":           str(output_file),
                "write_mode":     write_mode,           # ingest write_mode z def
                "dbt_mode":       dbt_template_mode,    # mode použitý pro template
                "downgraded":     downgraded,           # write_mode != full, ale chybí efektivní PK
                "obj_type":       obj_type,
                "custom_saved":   custom_preserved,
            }

        return results

    def post_generate(self, results: dict):
        for obj_name, info in results.items():
            if info["status"] == "skipped":
                print(f"  ⚠  {obj_name} přeskočen: {info['reason']}")
            else:
                # Jakýkoliv non-full mode (increment, increment_scd2, …) = incremental-family;
                # přesný mode je vidět v dbt_mode přes zvolenou šablonu.
                materialization = "table" if info["dbt_mode"] == "full" else "incremental"
                mode_glyph      = "↑" if materialization == "incremental" else "⊞"
                if info["downgraded"]:
                    note = f" [downgrade: write_mode={info['write_mode']}, chybí PK → full]"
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


def build_column_parts(cols_df, is_adls, indent="        "):
    """
    Z cols_df sestaví části pro dbt model šablonu:
      - source_columns: CAST([raw] AS typ) AS snake  (raw = PascalCase source_column_name
        pro ADLS, jinak snake default_column_name). CAST jen pro varchar; ostatní projdou.
      - pk_columns:     snake názvy efektivních PK, čárkou (PARTITION BY).
      - output_columns: snake názvy všech sloupců + log_pipeline_id (finální projekce).
    """
    source_exprs, pk_cols, out_cols = [], [], []
    for _, col in cols_df.iterrows():
        raw_col   = col["source_column_name"] if is_adls else col["default_column_name"]
        effective = col["custom_column_name"] or col["default_column_name"]
        eff_type  = col["custom_data_type"] or col["default_data_type"]
        cast_to   = eff_type if eff_type and eff_type.lower().startswith("varchar") else None
        expr      = f"CAST([{raw_col}] AS {cast_to})" if cast_to else f"[{raw_col}]"
        source_exprs.append(f"{expr} AS {effective}")
        out_cols.append(effective)
        # pk_columns tady = UNADJUSTED efektivní PK (bez write_mode/SCD2 stripping) –
        # správné pro full-load PARTITION BY. Increment/SCD2 šablony MUSÍ použít
        # write_mode-upravený klíč z generate() (pk_cols/unique_key), ne tento.
        if effective_is_primary_key(col.get("custom_is_primary_key"),
                                    col.get("default_is_primary_key")):
            pk_cols.append(effective)
    # Předpoklad: log_pipeline_id NENÍ v cols_df (audit sloupec přidaný Load vrstvou,
    # nikdy v ColumnDefinitions). Pokud by se to změnilo, sloupec se vyemituje 2x.
    out_cols.append("log_pipeline_id")
    return {
        "source_columns": (",\n" + indent).join(source_exprs),
        "pk_columns":     ", ".join(pk_cols),
        "output_columns": (",\n" + indent).join(out_cols),
    }
