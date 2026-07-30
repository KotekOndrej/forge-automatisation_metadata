from generators.base import BaseMetadataGenerator
from fabric.connection import get_fabric_connection
from fabric.source_definition import resolve_target_schema, is_lakehouse, is_adls
from utils.type_formatter import normalize_name, normalize_object_type
from utils.naming import S4_DEFAULT_PREFIX_PATTERN, s4_bronze_table_name


# object_type předregistrace (API/Lakehouse objekt bez nalodovaných dat → connector
# vrátí object_type=None). Ukládáme NULL, protože def.ObjectDefinitions.object_type je
# nullable (legacy řádky NULL mají). Pokud by na sloupci byl NOT NULL constraint, přepni
# na 'unset' – re-run po ingestu ho stejně přepíše na 'base_table'/'view'.
PREREGISTERED_OBJECT_TYPE = None   # ← změň na 'unset', pokud object_type neunese NULL


class ObjectGenerator(BaseMetadataGenerator):
    """
    Načte objekty ze zdrojové DB a uloží je do def.ObjectDefinitions.
    """

    def generate(self) -> dict:
        conn_str   = self.connector.build_connection_string(self.credentials, self.database_name)
        df_objects = self.connector.list_objects(conn_str, self.schema_name, self.object_list, self.is_lowercase)

        self.df_objects = df_objects
        # Case-insensitive na obou stranách – zdroj s is_lowercase=0 vrací původní
        # case a rovnat ho proti lowercased názvům by dávalo false-positive.
        found_names = {x.lower() for x in df_objects["object_name"]}
        self.objects_missing = [o for o in self.object_list if o.lower() not in found_names]

        results       = {}
        # target_schema je GENERICKÉ pro všechny zdroje ({short}_{db}_{schema} =
        # s4_qs4_c_300 pro S4 díky metadata-driven scope --database=qs4/--schema=c_300).
        # S4/ADLS se liší jen názvem TABULKY (strip Datasphere prefixu 3LT_) a tím, že
        # source zůstává raw 3LT_ název. Ostatní zdroje: target_table == source_table.
        adls          = is_adls(self.source_def)
        target_schema = resolve_target_schema(self.source_def, self.database_name, self.schema_name)
        if adls:
            prefix_pattern = (self.credentials or {}).get("source_prefix_pattern") or S4_DEFAULT_PREFIX_PATTERN

        conn = get_fabric_connection(write=True)
        try:
            cursor = conn.cursor()

            for _, obj_row in df_objects.iterrows():
                obj_name        = obj_row["object_name"]
                # INFORMATION_SCHEMA vrací 'BASE TABLE' / 'VIEW'; konvence frameworku je snake_case.
                # Předregistrace (API/Lakehouse bez dat) → connector vrátí None → object_type
                # zůstane NULL (nebo PREREGISTERED_OBJECT_TYPE); re-run po ingestu ho přepíše.
                obj_type        = normalize_object_type(obj_row["object_type"])   # → 'base_table' / 'view' / None
                obj_type        = obj_type if obj_type else PREREGISTERED_OBJECT_TYPE

                # source_table = co je v LH_Raw (S4: raw 3LT_ název, jinak normalizovaný název);
                # target_table = Bronze cíl (S4: přejmenovaný, jinak == source).
                if adls:
                    source_table = obj_name          # 3LT_… – case zachován (match je přes LOWER)
                    target_table = s4_bronze_table_name(obj_name, obj_row.get("folder"),
                                                        prefix_pattern)
                else:
                    source_table = normalize_name(obj_name, self.is_lowercase)
                    target_table = source_table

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
                    source_table,
                )
                existing = cursor.fetchone()

                if existing:
                    # object_type může mít existující řádek NULL (legacy) nebo zastaralý.
                    # Udržujeme čerstvé – ingest a model_generator z toho odvozují materializaci.
                    cursor.execute("""
                        UPDATE [def].[ObjectDefinitions]
                        SET object_type = ?
                        WHERE object_id = ?
                    """, obj_type, existing[0])
                    results[obj_name] = {"status": "exists"}
                else:
                    # Před INSERT ověř, že navržený target_table_name ještě není v rámci
                    # (source_definitions_id, target_schema_name) zabraný jiným source řádkem.
                    # Scénář: uživatel ručně přejmenoval target u řádku, aby se na bronze
                    # mapoval jiný název (např. source 'sales_order_fabric_migration_v' →
                    # target 'sales_order_v'). Pokud teď introspekce dotáhne i source view
                    # 'sales_order_v', INSERT s target_table_name='sales_order_v' by založil
                    # duplicitní target. Místo toho skip s warningem.
                    # Konflikt detekujeme i proti řádkům s active_flag=0 – deaktivovaný řádek
                    # cílový název pořád "drží" (jinak by se duplicita znovu vyrobila po
                    # případné reaktivaci).
                    cursor.execute("""
                        SELECT source_table_name
                        FROM [def].[ObjectDefinitions]
                        WHERE source_definitions_id    = ?
                          AND target_schema_name       = ?
                          AND LOWER(target_table_name) = LOWER(?)
                    """,
                        self.source_def["source_definitions_id"],
                        target_schema,
                        target_table,
                    )
                    claimed = cursor.fetchone()

                    if claimed:
                        results[obj_name] = {
                            "status":     "target_conflict",
                            "claimed_by": claimed[0],
                            "target":     target_table,
                        }
                        continue

                    cursor.execute("""
                        INSERT INTO [def].[ObjectDefinitions] (
                            source_definitions_id,
                            source_db_name,
                            source_schema_name,
                            source_table_name,
                            target_schema_name,
                            target_table_name,
                            layers_id,
                            write_mode,
                            active_flag,
                            object_type
                        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                        self.source_def["source_definitions_id"],
                        self.database_name.lower(),
                        self.schema_name.lower(),
                        source_table,
                        target_schema,
                        target_table,
                        1,
                        "full",
                        1,
                        obj_type,
                    )
                    results[obj_name] = {"status": "inserted",
                                         "target_schema": target_schema,
                                         "target_table":  target_table}

        finally:
            conn.close()

        return results

    def post_generate(self, results: dict):
        inserted   = [k for k, v in results.items() if v["status"] == "inserted"]
        existing   = [k for k, v in results.items() if v["status"] == "exists"]
        conflicts  = [(k, v) for k, v in results.items() if v["status"] == "target_conflict"]
        target_schema = resolve_target_schema(self.source_def, self.database_name, self.schema_name)

        if inserted:
            print(f"  ✓ Nově vloženo ({len(inserted)}):")
            for obj in inserted:
                info = results[obj]
                # S4 přejmenovává → ber uložené target názvy; jinak target == normalizovaný source.
                ts = info.get("target_schema", target_schema)
                tt = info.get("target_table", normalize_name(obj, self.is_lowercase))
                print(f"     + {obj} → {ts}.{tt}")

        if existing:
            print(f"  ⚠  Již existuje, přeskočeno ({len(existing)}):")
            for obj in existing:
                print(f"     ~ {obj}")

        if conflicts:
            print(f"  ✗ Konflikt targetu ({len(conflicts)}):")
            for obj, info in conflicts:
                print(f"     - {obj} → target '{info['target']}' už drží source '{info['claimed_by']}'")
            print(f"     (přejmenuj target ručně, nebo objekt vynech ze --objects)")

        if self.objects_missing:
            print(f"  ✗ Nenalezeno ve zdroji ({len(self.objects_missing)}):")
            for obj in self.objects_missing:
                print(f"     - {obj}")

        if inserted and is_lakehouse(self.source_def):
            print(f"  ℹ  Lakehouse/API zdroj: objekty založeny jako předregistrace (object_type prázdný, bez sloupců).")
            print(f"     Po nalodování dat (ingest pipeline) spusť `--generators metadata` znovu – doplní se object_type + sloupce.")