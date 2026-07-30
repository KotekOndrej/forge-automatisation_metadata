import pandas as pd
from config import INCREMENTAL_COLUMN_CANDIDATES
from generators.base import BaseMetadataGenerator, effective_is_primary_key
from fabric.connection import get_fabric_connection
from fabric.source_definition import is_adls
from utils.naming import pascal_to_snake
from utils.type_formatter import (
    normalize_name, normalize_object_type, format_data_type, apply_type_mapping, is_empty
)

# Lowercase set pro O(1) matching v detekční smyčce; pořadí priorit řeší
# INCREMENTAL_COLUMN_CANDIDATES (první nalezený kandidát v pořadí configu vyhrává).
_CANDIDATE_SET = {c.lower() for c in INCREMENTAL_COLUMN_CANDIDATES}


class ColumnGenerator(BaseMetadataGenerator):
    """
    Načte sloupce ze zdrojové DB a uloží je do def.ColumnDefinitions.

    Logika sloupců:
    - default_column_name     → skript vždy přepisuje (lowercase source_column_name)
    - default_data_type       → skript vždy přepisuje (formatted + mapped data type)
    - default_is_primary_key  → skript vždy přepisuje (server-truth z INFORMATION_SCHEMA)
    - custom_column_name      → pouze uživatel/enrich, skript nikdy nesahá
    - custom_data_type        → pouze uživatel/enrich, skript nikdy nesahá
    - custom_is_primary_key   → pouze uživatel/enrich, skript nikdy nesahá
                                (NULL = zdědit default, 1 = přidat PK, 0 = odebrat)

    Efektivní PK = COALESCE(custom_is_primary_key, default_is_primary_key).

    Inkrementální watermark: autodetekce podle config.INCREMENTAL_COLUMN_CANDIDATES
    (dnes 'valid_from'); plní ObjectDefinitions.increment_col jen když je NULL —
    ručně/enrichem nastavená hodnota má přednost a nikdy se nepřepisuje.
    """

    def __init__(self, *args, df_objects: pd.DataFrame = None, **kwargs):
        super().__init__(*args, **kwargs)
        self.df_objects = df_objects
        # ADLS/S4: názvy sloupců přijdou z Datasphere JSON v PascalCase → default_column_name
        # (fyzický LH_Raw/Bronze název) se dělá snake_case. SQL zdroje jedou normalize_name.
        self._is_adls   = is_adls(self.source_def)

    def generate(self) -> dict:
        # fetch_columns = jednotné rozhraní: SQL konektory jedou default (build+query+run),
        # ADLS konektor ho přepisuje (čte sloupce z JSON metadat). Generátor neřeší jak.
        df_columns = self.connector.fetch_columns(
            self.credentials, self.database_name, self.schema_name,
            self.object_list, self.is_lowercase,
        )

        # Předregistrace (API/Lakehouse): data ještě nenalodovaná → INFO_SCHEMA.COLUMNS
        # nevrátí nic. Sloupce se doplní až po ingestu (re-run metadata). Skip bez chyby,
        # ať nepadneme na prázdném df (chybějící sloupce pro filtrování / _enrich).
        if df_columns.empty:
            self.df_columns = df_columns
            names = self.df_objects["object_name"].tolist() if self.df_objects is not None else self.object_list
            for name in names:
                print(f"  ⚠  {name}: zatím žádné sloupce (data nenalodována) – přeskakuji, doplní se po ingestu.")
            return {}

        df_columns = self._enrich(df_columns)

        self.df_columns = df_columns
        results         = {}

        conn = get_fabric_connection(write=True)
        try:
            cursor = conn.cursor()

            for _, obj_row in self.df_objects.iterrows():
                obj_name        = obj_row["object_name"]
                # Snake_case konvence napříč frameworkem: 'view' / 'base_table'
                obj_type        = normalize_object_type(obj_row["object_type"])
                stored_obj_name = normalize_name(obj_name, self.is_lowercase)

                # Načti object_id
                cursor.execute("""
                    SELECT object_id
                    FROM [def].[ObjectDefinitions]
                    WHERE source_definitions_id  = ?
                      AND source_db_name         = ?
                      AND source_schema_name     = ?
                      AND LOWER(source_table_name) = LOWER(?)
                """,
                    self.source_def["source_definitions_id"],
                    self.database_name.lower(),
                    self.schema_name.lower(),
                    stored_obj_name,
                )
                obj_record = cursor.fetchone()
                if obj_record is None:
                    print(f"  ⚠  object_id nenalezen pro {obj_name}, přeskakuji.")
                    continue
                object_id = obj_record[0]

                src_cols            = df_columns[df_columns["object_name"] == obj_name]
                # Lowercase pro robust matching mezi uloženými a aktuálními sloupci.
                # SQL Server unique constraint na (object_id, source_column_name) je
                # case-insensitive (default collation), takže Python lookupy musí být
                # taky lowercase – jinak se při změně case ve zdroji (typicky alias
                # change ve view) spadne INSERT větev na unique violation, nebo
                # tombstone smyčka omylem označí mismatched sloupec is_deleted=1.
                src_col_names_lower = set(src_cols["column_name"].str.lower().tolist())

                # Existující sloupce v DB.
                # Klíč: lowercase source_column_name. Hodnota si pamatuje stored case
                # pro display v logu i pro UPDATE (self-heal case).
                # custom_column_name potřebujeme pro správné určení increment_col
                # (COALESCE custom, default) – ingest pipeline si z ObjectDefinitions.increment_col
                # bere effective name pro filtraci dat.
                cursor.execute("""
                    SELECT column_id, source_column_name, is_active, is_deleted,
                           custom_column_name, custom_is_primary_key
                    FROM [def].[ColumnDefinitions]
                    WHERE object_id = ?
                """, object_id)
                existing_rows = {
                    row[1].lower(): {
                        "column_id":             row[0],
                        "source_column_name":    row[1],
                        "is_active":             row[2],
                        "is_deleted":            row[3],
                        "custom_column_name":    row[4],
                        "custom_is_primary_key": row[5],
                    }
                    for row in cursor.fetchall()
                }

                stats             = {"inserted": [], "updated": [], "deleted": [], "inactive": []}
                found_candidates  = {}   # lowercase source name → effective name
                effective_pk_cols = []

                for _, col in src_cols.iterrows():
                    col_name = col["column_name"]
                    existing = existing_rows.get(col_name.lower())
                    vals     = self._prepare_vals(col)

                    # increment_col kandidáti = effective name (COALESCE custom, default).
                    # default je lowercase (z normalize_name), custom může uživatel přejmenovat.
                    if col_name.lower() in _CANDIDATE_SET:
                        found_candidates[col_name.lower()] = (
                            (existing and existing.get("custom_column_name"))
                            or vals["default_column_name"]
                        )

                    # Efektivní PK pro report: custom override (přežívá re-runy)
                    # má přednost před server-truth z aktuální introspekce.
                    custom_pk = existing.get("custom_is_primary_key") if existing else None
                    if effective_is_primary_key(custom_pk, vals["is_primary_key"]):
                        effective_pk_cols.append(col_name)

                    if existing is None:
                        # INSERT – custom_* zůstávají NULL (custom_is_primary_key
                        # implicitně – není v column listu), vyplní uživatel/enrich
                        cursor.execute("""
                            INSERT INTO [def].[ColumnDefinitions] (
                                object_id, source_column_name, ordinal_position,
                                source_data_type, formatted_data_type,
                                max_length, precision, scale,
                                is_nullable, default_is_primary_key, default_value, column_description,
                                default_column_name, default_data_type,
                                custom_column_name, custom_data_type,
                                is_active, is_deleted
                            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, NULL, NULL, 1, 0)
                        """,
                            object_id, col_name, vals["ordinal_position"],
                            vals["source_data_type"], vals["formatted_data_type"],
                            vals["max_length"], vals["precision"], vals["scale"],
                            vals["is_nullable"], vals["is_primary_key"],
                            vals["default_value"], vals["column_description"],
                            vals["default_column_name"], vals["default_data_type"],
                        )
                        stats["inserted"].append(col_name)

                    else:
                        # UPDATE – přepiš default_*, custom_* nikdy neměň.
                        # source_column_name self-healuje case ze zdroje: když se ve
                        # view změnil alias (např. valid_from → Valid_From), stored
                        # hodnota se srovná s aktuálním INFO_SCHEMA. Matching řádku
                        # je přes column_id (PK), takže přejmenování je bezpečné.
                        # default_is_primary_key je server-truth (jako is_nullable) –
                        # refresh při každém runu, ať změna PK ve zdroji propadne do
                        # contractu a model unique_key. Ruční override žije odděleně
                        # v custom_is_primary_key a re-run ho nikdy nesmaže.
                        cursor.execute("""
                            UPDATE [def].[ColumnDefinitions]
                            SET
                                source_column_name     = ?,
                                ordinal_position       = ?,
                                source_data_type       = ?,
                                formatted_data_type    = ?,
                                max_length             = ?,
                                precision              = ?,
                                scale                  = ?,
                                is_nullable            = ?,
                                default_is_primary_key = ?,
                                default_value          = ?,
                                column_description     = ?,
                                default_column_name    = ?,
                                default_data_type      = ?,
                                is_deleted             = 0,
                                updated_at             = SYSUTCDATETIME()
                            WHERE column_id = ?
                        """,
                            col_name,
                            vals["ordinal_position"],
                            vals["source_data_type"], vals["formatted_data_type"],
                            vals["max_length"], vals["precision"], vals["scale"],
                            vals["is_nullable"],
                            vals["is_primary_key"],
                            vals["default_value"], vals["column_description"],
                            vals["default_column_name"], vals["default_data_type"],
                            existing["column_id"],
                        )
                        stats["updated"].append(col_name)
                        if existing["is_active"] == 0:
                            stats["inactive"].append(col_name)

                # Smazané sloupce → is_deleted=1.
                # Porovnání lowercase ↔ lowercase (existing_rows klíče + src_col_names_lower)
                # zaručuje, že case mismatch ve view aliasu neoznačí existující sloupec
                # jako "zmizel ze zdroje". Display v statu si bere stored case z dictu.
                for col_key, existing in existing_rows.items():
                    if col_key not in src_col_names_lower and existing["is_deleted"] == 0:
                        cursor.execute("""
                            UPDATE [def].[ColumnDefinitions]
                            SET is_deleted = 1, updated_at = SYSUTCDATETIME()
                            WHERE column_id = ?
                        """, existing["column_id"])
                        stats["deleted"].append(existing["source_column_name"])

                # Inkrementální sloupec → aktualizuj ObjectDefinitions.
                # První nalezený kandidát v pořadí configu vyhrává.
                # write_mode='increment' platí i pro VIEW – ingest pipeline ho takhle
                # potřebuje (loaduje delta podle watermark sloupce). dbt stranu řeší
                # model_generator (bez efektivního PK downgrade na full/table).
                incremental_col = next(
                    (found_candidates[c.lower()]
                     for c in INCREMENTAL_COLUMN_CANDIDATES if c.lower() in found_candidates),
                    None,
                )

                # Ručně/enrichem nastavený increment_col má přednost – autodetekce
                # plní jen NULL. Re-detekci vynutíš: SET increment_col = NULL.
                cursor.execute(
                    "SELECT increment_col FROM [def].[ObjectDefinitions] WHERE object_id = ?",
                    object_id,
                )
                current_inc = cursor.fetchone()[0]

                if incremental_col:
                    if current_inc is None:
                        cursor.execute("""
                            UPDATE [def].[ObjectDefinitions]
                            SET
                                increment_col = ?,
                                write_mode    = CASE WHEN write_mode = 'full' THEN 'increment' ELSE write_mode END
                            WHERE object_id = ?
                        """, incremental_col, object_id)
                    elif current_inc.lower() != incremental_col.lower():
                        # Konflikt jen reportujeme, nikdy nepřepisujeme ruční hodnotu.
                        stats["increment_conflict"] = (current_inc, incremental_col)

                # Načti finální write_mode z DB pro výpis
                cursor.execute(
                    "SELECT write_mode FROM [def].[ObjectDefinitions] WHERE object_id = ?",
                    object_id,
                )
                stats["write_mode"]        = cursor.fetchone()[0]
                stats["obj_type"]          = obj_type
                # Finální stav: ruční hodnota (preserve) má přednost před autodetekcí.
                stats["incremental_col"]   = current_inc or incremental_col
                stats["effective_pk_cols"] = effective_pk_cols
                results[obj_name]          = stats

        finally:
            conn.close()

        return results

    def post_generate(self, results: dict):
        for obj_name, stats in results.items():
            # Efektivní PK (COALESCE custom, default) – custom override z registru
            # se počítá už v generate(); introspekční df tady nestačí.
            pk_cols  = stats["effective_pk_cols"]
            has_pk   = bool(pk_cols)
            obj_type = stats["obj_type"]   # už normalizovaný snake_case ('view' / 'base_table')

            print(f"\n  ┌─ {obj_name}  [{obj_type}]")
            print(f"  │  ✓ Nově vloženo   : {len(stats['inserted'])}")
            print(f"  │  ↺ Aktualizováno  : {len(stats['updated'])}")

            if has_pk:
                print(f"  │  ◇ Primární klíče (efektivní): {', '.join(pk_cols)}")
            else:
                hint = "view – PK není definován" if obj_type == "view" else "Tabulka nemá PK"
                print(f"  │  ⚠  {hint} – doplň: --generators enrich (nebo UPDATE custom_is_primary_key)")

            if stats["incremental_col"]:
                print(f"  │  ⟳ Inkrementální sloupec: {stats['incremental_col']}")

            if stats.get("increment_conflict"):
                old, new = stats["increment_conflict"]
                print(f"  │  ⚠  autodetekce našla '{new}', ale increment_col='{old}' – "
                      f"ponechávám (reset: SET increment_col = NULL)")

            # write_mode = pokyn pro ingest pipeline (full snapshot vs delta load)
            # materializace = co dbt vygeneruje – zrcadlí pravidlo model_generatoru:
            # increment* šablona jen s efektivním PK, jinak downgrade na full/table.
            write_mode      = stats["write_mode"]
            downgraded      = write_mode != "full" and not has_pk
            materialization = "table" if (write_mode == "full" or downgraded) else "incremental"
            mode_glyph      = "⊞" if materialization == "table" else "↑"
            print(f"  │  ⤵ write_mode (ingest)    : {write_mode}")
            print(f"  │  {mode_glyph} materializace (dbt)    : {materialization}"
                  + ("  ← chybí efektivní PK, dbt spadne na full/table" if downgraded else ""))

            if stats["deleted"]:
                print(f"  │  ✗ Smazáno ze zdroje (is_deleted=1):")
                for col in stats["deleted"]:
                    print(f"  │    - {col}")

            if stats["inactive"]:
                print(f"  │  ⚠  Neaktivní sloupce (is_active=0):")
                for col in stats["inactive"]:
                    print(f"  │    - {col}")

            print(f"  └{'─' * 50}")

    def _enrich(self, df: pd.DataFrame) -> pd.DataFrame:
        """Přidá formatted_data_type a default_data_type (po aplikaci mapování)."""
        df = df.copy()
        df["formatted_data_type"] = df.apply(
            lambda r: format_data_type(r["data_type"], r.get("max_length"), r.get("precision"), r.get("scale")),
            axis=1,
        )
        df["default_data_type"] = df.apply(
            lambda r: apply_type_mapping(r["formatted_data_type"], r["data_type"],
                                         self.type_mappings, r.get("max_length")),
            axis=1,
        )
        return df

    def _prepare_vals(self, col) -> dict:
        return {
            "source_data_type":    col["data_type"],
            "formatted_data_type": col["formatted_data_type"],
            "default_data_type":   col["default_data_type"],
            "default_column_name": (pascal_to_snake(col["column_name"]) if self._is_adls
                                    else normalize_name(col["column_name"], self.is_lowercase)),
            "ordinal_position":    int(col["ordinal_position"]),
            "max_length":          None if is_empty(col.get("max_length"))        else int(col["max_length"]),
            "precision":           None if is_empty(col.get("precision"))         else int(col["precision"]),
            "scale":               None if is_empty(col.get("scale"))             else int(col["scale"]),
            "is_nullable":         1 if str(col["is_nullable"]).upper() in ("YES", "TRUE", "1") else 0,
            "is_primary_key":      int(col["is_primary_key"]),
            "default_value":       None if pd.isna(col.get("default_value"))      else str(col["default_value"]),
            "column_description":  None if pd.isna(col.get("column_description")) else str(col["column_description"]),
        }