from generators.base import BaseGenerator
from fabric.connection import get_fabric_connection


class BucketMappingGenerator(BaseGenerator):
    """
    Píše do load.BucketMapping mapping (bucket × raw object) pro S2R ingest pipeline.

    BucketMapping je **primárně pro S2R** – Fabric ingest pipeline z něj čte, co
    má načíst do LH_Raw. Quick win generuje výhradně raw řádky:
      - object_type_id = TABLE  (lookup z def.ObjectType)
      - object_id      = FK na def.ObjectDefinitions.object_id
      - target_layer   = 'raw'
      - dbt_node_unique_id = NULL  (modely se neevidují; sloupec zůstává pro
                                    případné budoucí ruční zápisy cross-cutting bucketů)

    Bronze/silver/gold dbt modely se v BucketMappingu NEUKLÁDAJÍ. DbtBronzeSelectorsGenerator
    si je odvozuje z join BucketMapping → ObjectDefinitions podle naming convention
    sdílené s DbtModelGenerator (`stg_{table}_{db}_{schema}`).

    Pro každý objekt v --objects:
      1. Najde matching buckety v def.BucketInfo podle (source_definitions_id,
         source_database_name, source_schema_name).
         NULL v BucketInfo = wildcard. Bucket musí mít alespoň jedno kritérium NOT NULL.
         Bucket s code='DEFAULT' je vyloučen z normálního matchingu.
      2. DEFAULT bucket (code='DEFAULT') se VŽDY připojí navíc – slouží jako
         full-refresh / disaster recovery selector pokrývající všechny objekty.
         Pokud byl jediným bucketem (žádný explicit match), je to fellback.
      3. Objekt může spadnout do více bucketů současně (M:N).
      4. Pokud explicit match nic nevrátí a DEFAULT neexistuje → objekt se přeskočí.
      5. Pro každý matching bucket zapíše JEDEN raw řádek.

    Idempotence (UPSERT):
      Pro každý (bucket × object):
        - UPDATE existující řádek (pokud existuje) – obnoví object_type, target_layer,
          active_flag a generated_at, reaktivuje deaktivované záznamy.
        - INSERT nový řádek (pokud neexistuje).
      Nedestruktivní vůči ostatním sloupcům (dbt_node_unique_id, deactivation_reason
      pro manuálně přidané věci se nepřepisují, pokud nejsou v UPDATE listu).

    Atomic:
      Per (object) běží explicit transakce – pokud UPDATE/INSERT failne uprostřed,
      všechno se rollbackne.

    Sloupec `generated_from`:
      Na sloupci je CHECK constraint omezující povolené hodnoty. Quick win zatím
      nechává `generated_from = NULL` při INSERT (constraint NULL tolerují) a
      UPDATE ho neaktualizuje. Pokud chceš auditovat, kdo řádek založil, je
      potřeba buď přidat 'BucketMappingGenerator' do whitelistu constraintu,
      nebo ho dropnout.
    """

    def __init__(
        self,
        source_def:    dict,
        object_list:   list,
        database_name: str,
        schema_name:   str,
    ):
        super().__init__(source_def)
        self.object_list   = object_list
        self.database_name = database_name
        self.schema_name   = schema_name

    def validate(self):
        if not self.object_list:
            raise ValueError("object_list nesmí být prázdný.")
        if not self.database_name or not self.schema_name:
            raise ValueError("database_name a schema_name jsou povinné.")

    def generate(self) -> dict:
        source_id = self.source_def["source_definitions_id"]
        db        = self.database_name.lower()
        schema    = self.schema_name.lower()

        # write=True nastaví autocommit=True; přepneme na explicit transakce,
        # aby _wipe+_insert per object byl atomic.
        conn = get_fabric_connection(write=True)
        conn.autocommit = False
        try:
            cursor = conn.cursor()

            raw_type_id       = self._load_table_type_id(cursor)
            matching_buckets  = self._load_matching_buckets(cursor, source_id, db, schema)
            default_bucket_id = self._load_default_bucket_id(cursor)
            conn.commit()

            results = {}
            for obj_name in self.object_list:
                try:
                    obj = self._load_object(cursor, source_id, db, schema, obj_name)
                    if obj is None:
                        results[obj_name] = {
                            "status": "skipped",
                            "reason": "objekt nenalezen v def.ObjectDefinitions – spusť nejdřív metadata generátor",
                        }
                        conn.commit()
                        continue

                    object_id, _target_table = obj

                    bucket_ids = [b["bucket_id"] for b in matching_buckets]
                    fellback   = False

                    # DEFAULT bucket VŽDY připojit — slouží jako full-refresh / disaster
                    # recovery selector, který musí obsahovat všechny objekty. Když objekt
                    # nemá explicit match, DEFAULT je jediný (fellback=True).
                    if default_bucket_id is not None and default_bucket_id not in bucket_ids:
                        bucket_ids.append(default_bucket_id)
                        if not matching_buckets:
                            fellback = True

                    if not bucket_ids:
                        results[obj_name] = {
                            "status": "skipped",
                            "reason": "žádný explicit match a DEFAULT bucket (bucket_code='DEFAULT') v BucketInfo neexistuje",
                        }
                        conn.commit()
                        continue

                    insert_count, update_count = self._upsert_rows(cursor, bucket_ids, object_id, raw_type_id)
                    conn.commit()

                    results[obj_name] = {
                        "status":    "generated",
                        "object_id": object_id,
                        "buckets":   bucket_ids,
                        "fellback":  fellback,
                        "inserted":  insert_count,
                        "updated":   update_count,
                    }
                except Exception:
                    conn.rollback()
                    raise

            return results

        finally:
            conn.close()

    def post_generate(self, results: dict):
        generated = [(n, i) for n, i in results.items() if i["status"] == "generated"]
        skipped   = [(n, i) for n, i in results.items() if i["status"] == "skipped"]
        fellback  = [(n, i) for n, i in generated if i["fellback"]]

        for obj_name, info in generated:
            buckets_str = ", ".join(str(b) for b in info["buckets"])
            tag         = "  [DEFAULT fallback]" if info["fellback"] else ""
            print(f"  ✓ {obj_name} (object_id={info['object_id']}) → bucket_id [{buckets_str}]"
                  f"  (inserted={info['inserted']}, updated={info['updated']}){tag}")

        for obj_name, info in skipped:
            print(f"  ⚠  {obj_name} přeskočen: {info['reason']}")

        if fellback:
            print(f"\n  ℹ  {len(fellback)} objekt(ů) padlo do DEFAULT bucketu.")
            print(f"     Pro explicit match založ bucket v def.BucketInfo s vyplněnými")
            print(f"     source_definitions_id / source_database_name / source_schema_name.")

    # ──────────────────────────────────────────────────────────────
    # Pomocné metody
    # ──────────────────────────────────────────────────────────────

    def _load_table_type_id(self, cursor) -> int:
        """object_type_id pro label 'TABLE' z def.ObjectType (žádné hardcoded ID v kódu)."""
        cursor.execute("""
            SELECT object_type_id
            FROM [def].[ObjectType]
            WHERE object_type_label = 'TABLE'
        """)
        row = cursor.fetchone()
        if row is None:
            raise RuntimeError("def.ObjectType neobsahuje label 'TABLE'. Doplň ho.")
        return row[0]

    def _load_matching_buckets(self, cursor, source_id: int, db: str, schema: str) -> list[dict]:
        """
        Aktivní buckety, jejichž kritéria sedí na (source_id, db, schema).

        Pravidla:
          - NULL pole = wildcard pro daný rozměr.
          - Bucket musí mít ALESPOŇ JEDNO kritérium NOT NULL.
            Bucket s wildcardem na všem = "matchni cokoliv" = fakticky DEFAULT.
            Tyhle případy se z poolu vyloučí, ať se omylem nevyrobí mapping
            do "prázdných" bucketů (typicky čerstvě založený řádek bez kritérií).
          - Bucket s code='DEFAULT' je vyloučen vždy – řeší se jako fallback
            v generate() až když explicit match nic nevrátí.
        """
        cursor.execute("""
            SELECT bucket_id, bucket_code, bucket_label,
                   source_definitions_id, source_database_name, source_schema_name
            FROM [def].[BucketInfo]
            WHERE active_flag = 1
              AND (bucket_code IS NULL OR bucket_code <> 'DEFAULT')
              AND (source_definitions_id IS NOT NULL
                OR source_database_name  IS NOT NULL
                OR source_schema_name    IS NOT NULL)
              AND (source_definitions_id IS NULL OR source_definitions_id = ?)
              AND (source_database_name  IS NULL OR LOWER(source_database_name) = ?)
              AND (source_schema_name    IS NULL OR LOWER(source_schema_name)   = ?)
        """, source_id, db, schema)
        cols = [c[0] for c in cursor.description]
        return [dict(zip(cols, r)) for r in cursor.fetchall()]

    def _load_default_bucket_id(self, cursor) -> int | None:
        cursor.execute("""
            SELECT TOP 1 bucket_id
            FROM [def].[BucketInfo]
            WHERE bucket_code = 'DEFAULT' AND active_flag = 1
        """)
        row = cursor.fetchone()
        return row[0] if row else None

    def _load_object(self, cursor, source_id: int, db: str, schema: str, obj_name: str):
        cursor.execute("""
            SELECT object_id, target_table_name
            FROM [def].[ObjectDefinitions]
            WHERE source_definitions_id = ?
              AND source_db_name        = ?
              AND source_schema_name    = ?
              AND LOWER(source_table_name) = LOWER(?)
        """, source_id, db, schema, obj_name)
        row = cursor.fetchone()
        return (row[0], row[1]) if row else None

    def _upsert_rows(self, cursor, bucket_ids: list[int], object_id: int, raw_type_id: int) -> tuple[int, int]:
        """
        Pro každý bucket: UPDATE existující řádek (matched přes bucket_id+object_id),
        nebo INSERT pokud neexistuje. UPSERT funguje takhle:

          1. UPDATE WHERE bucket_id=? AND object_id=?   – obnoví známý řádek.
          2. Pokud cursor.rowcount == 0 (nic se neupdatovalo) → INSERT.

        Sloupec `generated_from` se nedotýká (UPDATE) ani neplní (INSERT → NULL)
        kvůli CK_BucketMapping_generated_from constraintu.

        Vrací (inserted_count, updated_count).
        """
        inserted = 0
        updated  = 0
        for bucket_id in bucket_ids:
            cursor.execute("""
                UPDATE [load].[BucketMapping]
                SET object_type_id      = ?,
                    target_layer        = 'raw',
                    active_flag         = 1,
                    deactivation_reason = NULL,
                    generated_at        = SYSUTCDATETIME()
                WHERE bucket_id = ? AND object_id = ?
            """, raw_type_id, bucket_id, object_id)

            if cursor.rowcount == 0:
                cursor.execute("""
                    INSERT INTO [load].[BucketMapping] (
                        bucket_id, object_type_id, object_id,
                        dbt_node_unique_id, target_layer,
                        active_flag, generated_at
                    ) VALUES (?, ?, ?, NULL, 'raw', 1, SYSUTCDATETIME())
                """, bucket_id, raw_type_id, object_id)
                inserted += 1
            else:
                updated += 1

        return inserted, updated
