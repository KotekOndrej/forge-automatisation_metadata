"""
Sdílené matching dotazy nad def.BucketInfo.

Jediný zdroj pravdy pro matching bucketů podle (source_id, db, schema) — používá
ho BucketMappingGenerator (přiřazení objektů do load.BucketMapping) i
BucketEnsureGenerator (kontrola, jestli by objekty spadly jen do DEFAULT).
"""


def load_matching_buckets(cursor, source_id: int, db: str, schema: str) -> list[dict]:
    """
    Aktivní buckety, jejichž kritéria sedí na (source_id, db, schema).

    Pravidla:
      - NULL pole = wildcard pro daný rozměr.
      - Bucket musí mít ALESPOŇ JEDNO kritérium NOT NULL. Bucket s wildcardem na
        všem = "matchni cokoliv" = fakticky DEFAULT; takové z poolu vyloučíme.
      - Bucket s code='DEFAULT' je vyloučen vždy – řeší se jako fallback v
        BucketMappingGenerator.generate() až když explicit match nic nevrátí.

    db/schema se předávají už lowercased (SQL porovnává LOWER(col) = ?).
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


def load_default_bucket_id(cursor) -> int | None:
    """bucket_id bucketu s code='DEFAULT' (fallback selector), nebo None."""
    cursor.execute("""
        SELECT TOP 1 bucket_id
        FROM [def].[BucketInfo]
        WHERE bucket_code = 'DEFAULT' AND active_flag = 1
    """)
    row = cursor.fetchone()
    return row[0] if row else None
