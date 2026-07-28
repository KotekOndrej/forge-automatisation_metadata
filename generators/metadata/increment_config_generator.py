import sys

from generators.base import BaseGenerator
from fabric.connection import get_fabric_connection


class IncrementConfigGenerator(BaseGenerator):
    """
    Interaktivní konfigurace write_mode, PK a increment_col pro libovolné objekty.

    Pro každý objekt v object_list:
      - Zobrazí aktuální write_mode, PK (zdroj: default/custom) a increment_col
      - Nabídne změnu write_mode (full ↔ increment)
      - Pokud increment:
          * PK chybí → vyzve k výběru sloupců
          * PK existuje → zobrazí skladbu a nabídne ponechání nebo změnu
        PK se vždy zapisuje jen do custom_is_primary_key.
      - Uloží změny do def.ObjectDefinitions a def.ColumnDefinitions

    Non-TTY: přeskočí bez promptu (neblokuje CI/pipeline).
    """

    def __init__(
        self,
        source_def:    dict,
        database_name: str,
        schema_name:   str,
        object_list:   list,
    ):
        super().__init__(source_def)
        self.database_name = database_name
        self.schema_name   = schema_name
        self.object_list   = object_list

    def validate(self):
        if not self.object_list:
            raise ValueError("object_list nesmí být prázdný.")

    def generate(self) -> dict:
        if not sys.stdin.isatty():
            return {"_meta": "noninteractive_skip"}

        conn = get_fabric_connection(write=True)
        results = {}
        try:
            cursor = conn.cursor()

            for obj_name in self.object_list:
                cursor.execute("""
                    SELECT object_id, object_type, write_mode, increment_col,
                           increment_definitions_id
                    FROM [def].[ObjectDefinitions]
                    WHERE source_definitions_id  = ?
                      AND LOWER(source_db_name)     = ?
                      AND LOWER(source_schema_name) = ?
                      AND LOWER(source_table_name)  = LOWER(?)
                """,
                    self.source_def["source_definitions_id"],
                    self.database_name.lower(),
                    self.schema_name.lower(),
                    obj_name,
                )
                row = cursor.fetchone()
                if row is None:
                    results[obj_name] = {"status": "not_found"}
                    continue

                object_id, object_type, write_mode, increment_col, increment_def_id = row
                obj_type_display = (object_type or "unknown").strip().lower()
                write_mode       = write_mode or "full"

                # Načti sloupce — čti obě PK pole
                cursor.execute("""
                    SELECT column_id, default_column_name, default_data_type,
                           default_is_primary_key, custom_is_primary_key
                    FROM [def].[ColumnDefinitions]
                    WHERE object_id = ?
                      AND is_active  = 1
                      AND is_deleted = 0
                    ORDER BY ordinal_position
                """, object_id)
                cols = [
                    {
                        "column_id":  r[0],
                        "name":       r[1],
                        "data_type":  r[2] or "",
                        "default_pk": bool(r[3]),
                        "custom_pk":  bool(r[4]) if r[4] is not None else False,
                    }
                    for r in cursor.fetchall()
                ]
                for c in cols:
                    c["is_pk"] = c["default_pk"] or c["custom_pk"]
                current_pks = [c for c in cols if c["is_pk"]]

                # Zobraz aktuální stav
                print(f"\n  ┌─ {obj_name}  [{obj_type_display}]")
                print(f"  │  write_mode   : {write_mode}")
                if current_pks:
                    pk_labels = [
                        f"{c['name']} ({'custom' if c['custom_pk'] else 'default'})"
                        for c in current_pks
                    ]
                    print(f"  │  PK           : {', '.join(pk_labels)}")
                else:
                    print(f"  │  PK           : (není nastaven)")
                print(f"  │  increment_col: {increment_col or '(není nastaven)'}")

                action = self._prompt_write_mode(write_mode)

                if action == "skip":
                    results[obj_name] = {"status": "skipped"}
                    print(f"  └─ přeskočeno")
                    continue

                new_write_mode  = action
                new_pk_col_ids  = None
                new_increment_col = None

                if new_write_mode == "increment":
                    new_pk_col_ids = self._prompt_pk_selection(cols, current_pks)
                    if new_pk_col_ids is None:
                        results[obj_name] = {"status": "skipped"}
                        print(f"  └─ přeskočeno")
                        continue

                    new_increment_col = self._prompt_increment_col(cols, increment_col)
                    if new_increment_col is None:
                        results[obj_name] = {"status": "skipped"}
                        print(f"  └─ přeskočeno")
                        continue

                    new_increment_def_id = self._prompt_increment_definition(cursor, increment_def_id)
                    if new_increment_def_id is None:
                        results[obj_name] = {"status": "skipped"}
                        print(f"  └─ přeskočeno")
                        continue
                else:
                    new_increment_def_id = None

                # Ulož write_mode, increment_col a increment_definitions_id
                cursor.execute("""
                    UPDATE [def].[ObjectDefinitions]
                    SET write_mode               = ?,
                        increment_col            = ?,
                        increment_definitions_id = ?
                    WHERE object_id = ?
                """, new_write_mode, new_increment_col, new_increment_def_id, object_id)

                # Ulož PK příznaky
                if new_write_mode == "increment" and new_pk_col_ids is not None:
                    for col in cols:
                        cursor.execute("""
                            UPDATE [def].[ColumnDefinitions]
                            SET custom_is_primary_key = ?,
                                updated_at            = SYSUTCDATETIME()
                            WHERE column_id = ?
                        """, 1 if col["column_id"] in new_pk_col_ids else 0, col["column_id"])
                else:
                    # full → vynuluj PK i increment_col
                    cursor.execute("""
                        UPDATE [def].[ColumnDefinitions]
                        SET custom_is_primary_key = 0,
                            updated_at            = SYSUTCDATETIME()
                        WHERE object_id = ?
                    """, object_id)

                new_pks = [c["name"] for c in cols if c["column_id"] in (new_pk_col_ids or [])]
                results[obj_name] = {
                    "status":                    "updated",
                    "write_mode":                new_write_mode,
                    "pk_cols":                   new_pks,
                    "increment_col":             new_increment_col,
                    "increment_definitions_id":  new_increment_def_id,
                }
                pk_label  = f", PK: {new_pks}" if new_pks else ""
                inc_label = f", increment_col: {new_increment_col}" if new_increment_col else ""
                def_label = f", increment_def_id: {new_increment_def_id}" if new_increment_def_id else ""
                print(f"  └─ ✓ write_mode={new_write_mode}{pk_label}{inc_label}{def_label}")

        finally:
            conn.close()

        return results

    # ──────────────────────────────────────────────────────────────────
    # Interaktivní prompty
    # ──────────────────────────────────────────────────────────────────

    def _prompt_write_mode(self, current_mode: str) -> str:
        """Vrátí 'full', 'increment', nebo 'skip'."""
        print(f"  │")
        if current_mode == "full":
            print(f"  │  Chceš změnit write_mode?")
            print(f"  │    [1] Ponechat full")
            print(f"  │    [2] Změnit na increment (bude vyžadovat výběr PK a increment_col)")
            print(f"  │    [s] Přeskočit")
            choice = input("  │  Volba [1/2/s] (Enter = 1): ").strip().lower()
            return {"": "full", "1": "full", "2": "increment"}.get(choice, "skip")
        else:
            print(f"  │  Chceš změnit konfiguraci?")
            print(f"  │    [1] Ponechat stávající konfiguraci")
            print(f"  │    [2] Přenastavit PK sloupce a increment_col")
            print(f"  │    [3] Změnit na full (PK a increment_col se vynulují)")
            print(f"  │    [s] Přeskočit")
            choice = input("  │  Volba [1/2/3/s] (Enter = 1): ").strip().lower()
            if choice in ("", "1"):
                return "skip"
            if choice == "2":
                return "increment"
            if choice == "3":
                return "full"
            return "skip"

    def _prompt_pk_selection(self, cols: list, current_pks: list) -> list | None:
        """
        Vrátí list column_id vybraných jako PK, nebo None (přeskočit objekt).

        Pokud PK existuje: nabídne ponechání ([1]) nebo změnu ([2]).
        Pokud PK neexistuje: rovnou zobrazí výběr sloupců.
        Výsledek se vždy zapíše do custom_is_primary_key.
        """
        print(f"  │")

        if current_pks:
            pk_summary = ", ".join(
                f"{c['name']} ({'custom' if c['custom_pk'] else 'default'})"
                for c in current_pks
            )
            print(f"  │  Aktuální PK: {pk_summary}")
            print(f"  │    [1] Ponechat aktuální PK")
            print(f"  │    [2] Změnit PK (zobrazí výběr sloupců)")
            print(f"  │    [s] Přeskočit")
            choice = input("  │  Volba [1/2/s] (Enter = 1): ").strip().lower()
            if choice in ("", "1"):
                return [c["column_id"] for c in current_pks]
            if choice == "s":
                return None
            # choice == "2" → padne dolů na výběr

        print(f"  │  Vyber PK sloupce (◇ = default PK, ★ = custom PK):")
        for i, col in enumerate(cols, 1):
            if col["custom_pk"]:
                mark = "★"
            elif col["default_pk"]:
                mark = "◇"
            else:
                mark = " "
            print(f"  │  {mark} [{i:2d}] {col['name']:<45} {col['data_type']}")
        raw = input("  │  Čísla sloupců pro PK oddělená čárkou (s = přeskočit): ").strip()
        if raw.lower() == "s" or not raw:
            return None
        try:
            indices  = [int(x.strip()) - 1 for x in raw.split(",") if x.strip()]
            selected = [cols[i]["column_id"] for i in indices if 0 <= i < len(cols)]
            return selected if selected else None
        except (ValueError, IndexError):
            print(f"  │  ⚠  Neplatný vstup, přeskakuji.")
            return None

    def _prompt_increment_col(self, cols: list, current_increment_col: str | None) -> str | None:
        """
        Vrátí název sloupce pro increment_col, nebo None (přeskočit celý objekt).
        Zobrazí jen sloupce vhodné jako increment kandidáti (date/int/bigint typy).
        Číslování odpovídá seznamu ze _prompt_pk_selection.
        Enter bez hodnoty = ponechat aktuální (pokud existuje).
        """
        _INCREMENT_TYPES = ("date", "datetime", "datetime2", "smalldatetime",
                            "int", "bigint", "smallint", "tinyint")
        candidates = [
            (i + 1, col) for i, col in enumerate(cols)
            if col["data_type"].split("(")[0].lower() in _INCREMENT_TYPES
        ]

        print(f"  │")
        print(f"  │  Vyber increment_col (★ = aktuální; číslování dle seznamu výše):")
        if candidates:
            for num, col in candidates:
                mark = "★" if col["name"] == current_increment_col else " "
                print(f"  │  {mark} [{num:2d}] {col['name']:<45} {col['data_type']}")
        else:
            print(f"  │      (žádné datum/int sloupce nenalezeny – zadej číslo ze seznamu výše)")

        enter_hint = f"Enter = ponechat '{current_increment_col}'" if current_increment_col else "povinné"
        raw = input(f"  │  Číslo sloupce ({enter_hint} / s = přeskočit): ").strip()

        if raw.lower() == "s":
            return None
        if not raw:
            if current_increment_col:
                return current_increment_col
            print(f"  │  ⚠  increment_col je povinný pro increment mode, přeskakuji.")
            return None
        try:
            idx = int(raw.strip()) - 1
            if 0 <= idx < len(cols):
                return cols[idx]["name"]
            print(f"  │  ⚠  Číslo mimo rozsah, přeskakuji.")
            return None
        except ValueError:
            print(f"  │  ⚠  Neplatný vstup, přeskakuji.")
            return None

    def _prompt_increment_definition(self, cursor, current_def_id) -> int | None:
        """
        Vrátí ID záznamu z [def].[IncrementDefinitions], nebo None (přeskočit objekt).
        Uživatel může vybrat existující záznam nebo interaktivně založit nový.
        """
        cursor.execute("""
            SELECT increment_definitions_id, description,
                   incremental_interval_in_days, increment_column_type
            FROM [def].[IncrementDefinitions]
            ORDER BY increment_definitions_id
        """)
        rows = cursor.fetchall()

        print(f"  │")
        print(f"  │  Vyber IncrementDefinition (★ = aktuální):")
        print(f"  │    [ 0] Založit nový záznam")
        for i, row in enumerate(rows, 1):
            def_id, desc, interval_days, col_type = row
            mark = "★" if def_id == current_def_id else " "
            print(f"  │  {mark} [{i:2d}] {desc:<40} interval={interval_days}d  type={col_type}")
        print(f"  │    [ s] Přeskočit")

        while True:
            enter_hint = f"Enter = ponechat ID={current_def_id}" if current_def_id else "zadej číslo"
            raw = input(f"  │  Volba ({enter_hint} / s = přeskočit): ").strip().lower()

            if raw == "s":
                return None
            if not raw:
                if current_def_id:
                    return current_def_id
                print(f"  │  ⚠  increment_definitions_id je povinný – zadej číslo.")
                continue
            if raw == "0":
                return self._create_increment_definition(cursor)
            try:
                idx = int(raw) - 1
                if 0 <= idx < len(rows):
                    return rows[idx][0]
                print(f"  │  ⚠  Číslo mimo rozsah (0–{len(rows)}), zkus znovu.")
            except ValueError:
                print(f"  │  ⚠  Neplatný vstup, zadej číslo.")

    def _create_increment_definition(self, cursor) -> int | None:
        """Interaktivně založí nový záznam v [def].[IncrementDefinitions]."""
        print(f"  │  Nový IncrementDefinition:")

        description = input("  │    description            : ").strip()
        if not description:
            print(f"  │  ⚠  description nesmí být prázdný, přeskakuji.")
            return None

        interval_raw = input("  │    incremental_interval_in_days : ").strip()
        try:
            interval_days = int(interval_raw)
        except ValueError:
            print(f"  │  ⚠  Neplatná hodnota – musí být celé číslo, přeskakuji.")
            return None

        col_type = input("  │    increment_column_type   : ").strip()
        if not col_type:
            print(f"  │  ⚠  increment_column_type nesmí být prázdný, přeskakuji.")
            return None

        cursor.execute("""
            INSERT INTO [def].[IncrementDefinitions]
                (description, incremental_interval_in_days, increment_column_type)
            VALUES (?, ?, ?)
        """, description, interval_days, col_type)
        cursor.execute("SELECT SCOPE_IDENTITY()")
        new_id = int(cursor.fetchone()[0])
        print(f"  │  ✓ Nový IncrementDefinition ID={new_id} vytvořen.")
        return new_id

    def post_generate(self, results: dict):
        if results.get("_meta") == "noninteractive_skip":
            print(f"  ℹ  Non-TTY režim – interaktivní konfigurace view přeskočena.")
            return
        updated   = [k for k, v in results.items() if v.get("status") == "updated"]
        skipped   = [k for k, v in results.items() if v.get("status") == "skipped"]
        not_found = [k for k, v in results.items() if v.get("status") == "not_found"]
        if not_found:
            print(f"  ⚠  {len(not_found)} objektů nenalezeno v ObjectDefinitions.")
        if skipped:
            print(f"  ℹ  {len(skipped)} view(ů) přeskočeno uživatelem.")
        if updated:
            print(f"  ✓ {len(updated)} view(ů) aktualizováno.")
