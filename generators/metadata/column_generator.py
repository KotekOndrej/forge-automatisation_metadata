import pandas as pd
from generators.base import BaseMetadataGenerator
from fabric.connection import get_fabric_connection
from utils.type_formatter import (
    normalize_name, normalize_object_type, format_data_type, apply_type_mapping, is_empty
)

INCREMENTAL_COLUMN_NAME = "valid_from"


class ColumnGenerator(BaseMetadataGenerator):
    """
    Načte sloupce ze zdrojové DB a uloží je do def.ColumnDefinitions.

    Logika sloupců:
    - default_column_name  → skript vždy přepisuje (lowercase source_column_name)
    - default_data_type    → skript vždy přepisuje (formatted + mapped data type)
    - custom_column_name   → pouze uživatel, skript nikdy nesahá
    - custom_data_type     → pouze uživatel, skript nikdy nesahá
    """

    def __init__(self, *args, df_objects: pd.DataFrame = None, **kwargs):
        super().__init__(*args, **kwargs)
        self.df_objects = df_objects

    def generate(self) -> dict:
        conn_str   = self.connector.build_connection_string(self.credentials, self.database_name)
        query      = self.connector.get_column_query(self.schema_name, self.object_list, self.is_lowercase)
        df_columns = self.connector.run_query(conn_str, query)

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
                    SELECT column_id, source_column_name, is_active, is_deleted, custom_column_name
                    FROM [def].[ColumnDefinitions]
                    WHERE object_id = ?
                """, object_id)
                existing_rows = {
                    row[1].lower(): {
                        "column_id":          row[0],
                        "source_column_name": row[1],
                        "is_active":          row[2],
                        "is_deleted":         row[3],
                        "custom_column_name": row[4],
                    }
                    for row in cursor.fetchall()
                }

                stats           = {"inserted": [], "updated": [], "deleted": [], "inactive": []}
                incremental_col = None

                for _, col in src_cols.iterrows():
                    col_name = col["column_name"]
                    existing = existing_rows.get(col_name.lower())
                    vals     = self._prepare_vals(col)

                    # increment_col = effective name (COALESCE custom, default).
                    # default je lowercase (z normalize_name), custom může uživatel přejmenovat.
                    if col_name.lower() == INCREMENTAL_COLUMN_NAME:
                        incremental_col = (
                            (existing and existing.get("custom_column_name"))
                            or vals["default_column_name"]
                        )

                    if existing is None:
                        # INSERT – custom_* zůstávají NULL, vyplní uživatel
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
                        # default_is_primary_key je server-truth (jako is_nullable) – refresh
                        # při každém runu, ať změna PK ve zdroji propadne do contractu
                        # a model unique_key.
                        cursor.execute("""
                            UPDATE [def].[ColumnDefinitions]
                            SET
                                source_column_name      = ?,
                                ordinal_position        = ?,
                                source_data_type        = ?,
                                formatted_data_type     = ?,
                                max_length              = ?,
                                precision               = ?,
                                scale                   = ?,
                                is_nullable             = ?,
                                default_is_primary_key  = ?,
                                default_value       = ?,
                                column_description  = ?,
                                default_column_name = ?,
                                default_data_type   = ?,
                                is_deleted          = 0,
                                updated_at          = SYSUTCDATETIME()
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
                # write_mode='increment' platí i pro VIEW – ingest pipeline ho takhle potřebuje
                # (loaduje delta podle valid_from). Materializaci v dbt řeší model_generator
                # (pro VIEW vždy 'table' bez ohledu na write_mode).
                if incremental_col:
                    cursor.execute("""
                        UPDATE [def].[ObjectDefinitions]
                        SET
                            increment_col = CASE WHEN increment_col IS NULL THEN ? ELSE increment_col END,
                            write_mode    = CASE WHEN write_mode = 'full' THEN 'increment' ELSE write_mode END
                        WHERE object_id = ?
                    """, incremental_col, object_id)

                # Načti finální write_mode z DB pro výpis
                cursor.execute(
                    "SELECT write_mode FROM [def].[ObjectDefinitions] WHERE object_id = ?",
                    object_id,
                )
                stats["write_mode"]      = cursor.fetchone()[0]
                stats["obj_type"]        = obj_type
                stats["incremental_col"] = incremental_col
                results[obj_name]        = stats

        finally:
            conn.close()

        return results

    def post_generate(self, results: dict):
        for obj_name, stats in results.items():
            obj_cols = self.df_columns[self.df_columns["object_name"] == obj_name]
            has_pk   = obj_cols["is_primary_key"].any()
            obj_type = stats["obj_type"]   # už normalizovaný snake_case ('view' / 'base_table')

            print(f"\n  ┌─ {obj_name}  [{obj_type}]")
            print(f"  │  ✓ Nově vloženo   : {len(stats['inserted'])}")
            print(f"  │  ↺ Aktualizováno  : {len(stats['updated'])}")

            if has_pk:
                # PK sloupce v ordinal_position pořadí pro stabilní výpis (= jak
                # je definuje zdroj). Display source case z INFO_SCHEMA, ne lowercase.
                pk_cols = (
                    obj_cols[obj_cols["is_primary_key"] == 1]
                    .sort_values("ordinal_position")["column_name"]
                    .tolist()
                )
                print(f"  │  ◇ Primární klíče: {', '.join(pk_cols)}")
            else:
                if obj_type == "view":
                    print(f"  │  ⚠  view – PK není definován, lze doplnit ručně v ColumnDefinitions")
                else:
                    print(f"  │  ⚠  Tabulka nemá PK – zkontrolujte zdroj nebo doplňte ručně")

            if stats["incremental_col"]:
                print(f"  │  ⟳ Inkrementální sloupec: {stats['incremental_col']}")

            # write_mode = pokyn pro ingest pipeline (full snapshot vs delta load)
            # materializace = co dbt vygeneruje (table vs incremental)
            # Pro view se materializace vždy override'uje na 'table' (PK chybí → MERGE selže)
            write_mode      = stats["write_mode"]
            is_view         = obj_type == "view"
            materialization = "table" if is_view else ("incremental" if write_mode == "increment" else "table")
            mode_glyph      = "⊞" if materialization == "table" else "↑"
            print(f"  │  ⤵ write_mode (ingest)    : {write_mode}")
            print(f"  │  {mode_glyph} materializace (dbt)    : {materialization}"
                  + ("  ← view override (table místo incremental)" if is_view and write_mode == "increment" else ""))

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
            lambda r: apply_type_mapping(r["formatted_data_type"], r["data_type"], self.type_mappings),
            axis=1,
        )
        return df

    def _prepare_vals(self, col) -> dict:
        return {
            "source_data_type":    col["data_type"],
            "formatted_data_type": col["formatted_data_type"],
            "default_data_type":   col["default_data_type"],
            "default_column_name": normalize_name(col["column_name"], self.is_lowercase),
            "ordinal_position":    int(col["ordinal_position"]),
            "max_length":          None if is_empty(col.get("max_length"))        else int(col["max_length"]),
            "precision":           None if is_empty(col.get("precision"))         else int(col["precision"]),
            "scale":               None if is_empty(col.get("scale"))             else int(col["scale"]),
            "is_nullable":         1 if str(col["is_nullable"]).upper() in ("YES", "TRUE", "1") else 0,
            "is_primary_key":      int(col["is_primary_key"]),
            "default_value":       None if pd.isna(col.get("default_value"))      else str(col["default_value"]),
            "column_description":  None if pd.isna(col.get("column_description")) else str(col["column_description"]),
        }