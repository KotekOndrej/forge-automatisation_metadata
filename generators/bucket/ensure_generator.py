import sys

from generators.base import BaseGenerator
from generators.bucket.queries import load_matching_buckets
from fabric.connection import get_fabric_connection
from fabric.source_definition import is_lakehouse


class BucketEnsureGenerator(BaseGenerator):
    """
    Interaktivní založení bucketu, když by objekty v aktuálním běhu nespadly do
    žádného explicit bucketu (jen do DEFAULT).

    Ptá se JEDNOU za běh (ne per objekt) – všechny objekty v běhu sdílí stejné
    (source_id, db, schema), takže matching bucketu je pro celý běh společný.

    Chování generate():
      1. Načte matching buckety (sdílená SQL s BucketMappingGenerator).
         Match existuje → status 'exists', nic se nezakládá (žádný prompt).
      2. Žádný match (objekty by spadly jen do DEFAULT):
         - allow_create=False (--all-active) → 'readonly_skip' (regenerace nemění BucketInfo).
         - non-TTY → 'noninteractive_skip' (neblokuje CI/pipeline).
         - TTY → menu 3 granularit (per-schema / per-database / per-source / skip).
           Volba 's' → 'user_skipped'. Jinak INSERT do def.BucketInfo.
      3. Kolize bucket_code (UNIQUE): aktivní → 'exists'; neaktivní → nabídne reaktivaci.

    Po založení (a u API/Lakehouse zdrojů) vypíše backfill varování o pořadí
    ingest → doplnění metadat → dbt.

    BucketMappingGenerator, který běží hned po tomto kroku, nový bucket vidí
    (čerstvé spojení + autocommit) a rovnou do něj objekty namapuje.
    """

    GRANULARITIES = ("schema", "database", "source")

    def __init__(
        self,
        source_def:    dict,
        database_name: str,
        schema_name:   str,
        allow_create:  bool = True,
    ):
        super().__init__(source_def)
        self.database_name = database_name
        self.schema_name   = schema_name
        # allow_create=False → read-only režim (typicky --all-active): nikdy nezaloží
        # ani se neptá, ať hromadná regenerace nemutuje def.BucketInfo.
        self.allow_create  = allow_create

    def validate(self):
        if not self.database_name or not self.schema_name:
            raise ValueError("database_name a schema_name jsou povinné.")

    def generate(self) -> dict:
        source_id = self.source_def["source_definitions_id"]
        db_lc     = self.database_name.lower()
        sch_lc    = self.schema_name.lower()

        conn = get_fabric_connection(write=True)  # autocommit=True
        try:
            cursor = conn.cursor()

            matches = load_matching_buckets(cursor, source_id, db_lc, sch_lc)
            if matches:
                # bucket_code může být NULL (per-db/legacy buckety bez kódu) → fallback
                # na label/id, ať ', '.join() v post_generate nepadne na None.
                labels = [m["bucket_code"] or m["bucket_label"] or f"id={m['bucket_id']}"
                          for m in matches]
                return {"status": "exists", "buckets": labels}

            # Žádný explicit match → objekty by spadly jen do DEFAULT.
            if not self.allow_create:
                return {"status": "readonly_skip"}
            if not sys.stdin.isatty():
                return {"status": "noninteractive_skip"}

            gran = self._prompt(source_id)
            if gran is None:
                return {"status": "user_skipped"}

            label, code, crit = self._derive(gran, source_id)
            description       = self._describe(gran)

            # Kolize na UNIQUE bucket_code
            cursor.execute(
                "SELECT bucket_id, active_flag FROM [def].[BucketInfo] WHERE bucket_code = ?",
                code,
            )
            row = cursor.fetchone()
            if row is not None:
                bucket_id, active = row
                if active:
                    return {"status": "exists", "buckets": [code],
                            "note": "bucket_code už existuje a je aktivní"}
                if not self._confirm(f"Bucket '{code}' existuje, ale je neaktivní. Reaktivovat?"):
                    return {"status": "user_skipped"}
                cursor.execute("""
                    UPDATE [def].[BucketInfo]
                    SET active_flag           = 1,
                        bucket_label          = ?,
                        source_definitions_id = ?,
                        source_database_name  = ?,
                        source_schema_name    = ?
                    WHERE bucket_id = ?
                """, label, crit[0], crit[1], crit[2], bucket_id)
                return {"status": "reactivated", "bucket_id": bucket_id, "code": code, "label": label}

            cursor.execute("""
                INSERT INTO [def].[BucketInfo]
                    (bucket_label, description, bucket_code, source_definitions_id,
                     source_database_name, source_schema_name, active_flag)
                OUTPUT INSERTED.bucket_id
                VALUES (?, ?, ?, ?, ?, ?, 1)
            """, label, description, code, crit[0], crit[1], crit[2])
            new_id = cursor.fetchone()[0]
            return {"status": "created", "bucket_id": new_id, "code": code,
                    "label": label, "granularity": gran}
        finally:
            conn.close()

    # ──────────────────────────────────────────────────────────────
    # Odvození naming convention (README – Naming konvence pro buckety)
    # ──────────────────────────────────────────────────────────────
    def _derive(self, gran: str, source_id: int) -> tuple[str, str, tuple]:
        """Vrátí (bucket_label, bucket_code, (source_id, db|None, schema|None))."""
        db    = self.database_name   # original case do labelu i kritérií (matching je case-insensitive)
        sch   = self.schema_name
        short = self.source_def["short_name"]
        if gran == "schema":
            return (f"{db}_{sch}", f"S{source_id}_{db.upper()}_{sch.upper()}", (source_id, db, sch))
        if gran == "database":
            return (f"{db}", f"S{source_id}_{db.upper()}", (source_id, db, None))
        if gran == "source":
            return (f"{short}", f"S{source_id}", (source_id, None, None))
        raise ValueError(f"neznámá granularita: {gran}")

    def _describe(self, gran: str) -> str:
        """Auto-popis do NOT NULL sloupce description."""
        sid = self.source_def["source_definitions_id"]
        db, sch, short = self.database_name, self.schema_name, self.source_def["short_name"]
        if gran == "schema":
            return f"Per-schema bucket – {db}.{sch} (source_id={sid}). Auto: bucket_ensure."
        if gran == "database":
            return f"Per-database bucket – {db} (source_id={sid}). Auto: bucket_ensure."
        if gran == "source":
            return f"Per-source bucket – {short} (source_id={sid}). Auto: bucket_ensure."
        return "Auto: bucket_ensure."

    def _prompt(self, source_id: int) -> str | None:
        """Interaktivní menu. Vrací 'schema'/'database'/'source' nebo None (skip)."""
        _, code_s, _ = self._derive("schema",   source_id)
        _, code_d, _ = self._derive("database", source_id)
        _, code_p, _ = self._derive("source",   source_id)
        db, sch = self.database_name, self.schema_name
        print(f"\n  ℹ  Objekty ({db} / {sch}) nematchnou žádný explicit bucket — spadly by jen do DEFAULT.")
        print( "     Chceš založit bucket?")
        print(f"       [1] per-schema  (doporučeno)  code={code_s}   naparuje: src={source_id} + db={db} + schema={sch}")
        print(f"       [2] per-database              code={code_d}   naparuje: src={source_id} + db={db} (všechna schémata)")
        print(f"       [3] per-source                code={code_p}   naparuje: src={source_id} (celý zdroj)")
        print( "       [s] přeskočit (objekty zůstanou v DEFAULT)")
        choice = input("  Volba [1/2/3/s] (Enter = 1): ").strip().lower()
        return {"": "schema", "1": "schema", "2": "database", "3": "source", "s": None}.get(choice, "schema")

    def _confirm(self, question: str) -> bool:
        return input(f"  {question} [a/N]: ").strip().lower() in ("a", "y", "ano", "yes")

    def post_generate(self, result: dict):
        status = result["status"]
        if status == "created":
            print(f"  ✓ Bucket vytvořen: {result['code']} ({result['label']}, id={result['bucket_id']})")
            print(f"     → BucketMappingGenerator ho v tomto běhu rovnou namapuje.")
            self._maybe_backfill_warning(result.get("bucket_id"))
        elif status == "reactivated":
            print(f"  ✓ Bucket reaktivován: {result['code']} (id={result['bucket_id']}).")
            self._maybe_backfill_warning(result.get("bucket_id"))
        elif status == "exists":
            note = f"  ({result['note']})" if result.get("note") else ""
            print(f"  ✓ Bucket už existuje: {', '.join(result['buckets'])} — nic nezakládám.{note}")
        elif status == "user_skipped":
            print(f"  ℹ  Přeskočeno uživatelem — objekty zůstanou v DEFAULT.")
        elif status == "readonly_skip":
            print(f"  ℹ  --all-active: read-only, buckety se v tomto režimu nezakládají.")
        elif status == "noninteractive_skip":
            print(f"  ℹ  Žádný explicit bucket a běh není interaktivní (non-TTY) — nic se nezaložilo.")
            print(f"     Objekty spadnou do DEFAULT. Pro založení bucketu spusť v terminálu.")

    def _maybe_backfill_warning(self, bucket_id):
        if not is_lakehouse(self.source_def):
            return
        bid = bucket_id if bucket_id is not None else "<id>"
        print(f"\n  ⚠⚠  API/Lakehouse ZDROJ — POŘADÍ JE KRITICKÉ. Bucket (id={bid}) má zatím jen")
        print(f"      předregistrované objekty (bez nalodovaných dat).")
        print(f"        1) Pusť ingest pipeline DP_orchestration pro bucket_id={bid} (data → LH_Raw).")
        print(f"        2) Pusť znovu `forge --source-id {self.source_def['source_definitions_id']} --generators metadata`")
        print(f"           (doplnění metadat/sloupců z Lakehouse INFORMATION_SCHEMA).")
        print(f"        3) TEPRVE POTOM pusť dbt generátory.")
