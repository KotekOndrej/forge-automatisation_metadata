# ============================================================
# On-Prem DB Introspection – lokální Python skript
# Závislosti: pyodbc, pandas, sqlalchemy, azure-identity, azure-keyvault-secrets
# ============================================================


# %%
# ------------------------------------------------------------
# CELL 1 – Importy
# ------------------------------------------------------------
import json
import math
import time
import pyodbc
import pandas as pd

from azure.identity         import InteractiveBrowserCredential
from azure.keyvault.secrets import SecretClient


# %%
# ------------------------------------------------------------
# CELL 2 – Konfigurace připojení k Fabric SQL DB
# ------------------------------------------------------------
FABRIC_SQL_DB_ENDPOINT = "rdtlpqrjbtvexhmk4sv32b4glq-qysahmaffdsedi4uui6rtdz3y4.database.fabric.microsoft.com"
FABRIC_SQL_DATABASE    = "DB_Config-830a99cc-608b-4790-8a61-1768534b2b83"
FABRIC_USER            = "ondrej.kotek@mattoni.cz"


def get_fabric_connection(write: bool = False, retries: int = 3, delay: int = 10) -> pyodbc.Connection:
    conn_str = (
        f"Driver={{ODBC Driver 18 for SQL Server}};"
        f"Server=tcp:{FABRIC_SQL_DB_ENDPOINT},1433;"
        f"Database={FABRIC_SQL_DATABASE};"
        f"Authentication=ActiveDirectoryInteractive;"
        f"UID={FABRIC_USER};"
        f"Encrypt=yes;TrustServerCertificate=no;"
        f"Connection Timeout=30;"
    )
    last_error = None
    for attempt in range(1, retries + 1):
        try:
            conn = pyodbc.connect(conn_str)
            if write:
                conn.autocommit = True
            return conn
        except pyodbc.OperationalError as e:
            last_error = e
            print(f"  ⚠  Připojení selhalo (pokus {attempt}/{retries}), čekám {delay}s...")
            if attempt < retries:
                time.sleep(delay)

    raise last_error


# %%
# ------------------------------------------------------------
# CELL 3 – Vstupní parametry (argumenty příkazové řádky)
# ------------------------------------------------------------
import argparse

parser = argparse.ArgumentParser(description="On-Prem DB Introspection")

parser.add_argument("--source-id",   type=int,   default=None, help="ID zdroje z SourceDefinitions")
parser.add_argument("--source-name", type=str,   default=None, help="Název zdroje z SourceDefinitions")
parser.add_argument("--database",    type=str,   required=True, help="Název databáze na zdroji")
parser.add_argument("--schema",      type=str,   default="dbo", help="Název schématu (default: dbo)")
parser.add_argument("--objects",     type=str,   required=True, help="Objekty oddělené čárkou: Customer,Order,Product")

args = parser.parse_args()

if not args.source_id and not args.source_name:
    parser.error("Zadej alespoň --source-id nebo --source-name.")

source_id   = args.source_id
source_name = args.source_name
database_name = args.database
schema_name   = args.schema
object_list   = [o.strip() for o in args.objects.split(",") if o.strip()]

if not object_list:
    parser.error("--objects nesmí být prázdný.")

print("\n" + "─" * 60)
print("Zadané parametry:")
print(f"  source_id    : {source_id}")
print(f"  source_name  : {source_name}")
print(f"  database     : {database_name}")
print(f"  schema       : {schema_name}")
print(f"  objekty      : {', '.join(object_list)}")
print("─" * 60)


# %%
# ------------------------------------------------------------
# CELL 4 – Načtení SourceDefinition + SourceType
# ------------------------------------------------------------

def load_source_definition(source_id=None, source_name=None) -> dict:
    if source_id is not None:
        where_clause = f"sd.source_definitions_id = {source_id}"
    else:
        where_clause = f"sd.source_name = '{source_name}'"

    query = f"""
        SELECT
            sd.source_definitions_id,
            sd.source_name,
            sd.short_name,
            st.source_type_id,
            st.source_type_name,
            sd.key_vault_url,
            sd.key_vault_secrets_json,
            sd.connection_json,
            sd.is_lowercase
        FROM [def].[SourceDefinitions] sd
        JOIN [def].[SourceType]        st ON sd.source_type_id = st.source_type_id
        WHERE {where_clause}
          AND st.is_active = 1
    """
    conn = get_fabric_connection()
    try:
        cursor = conn.cursor()
        cursor.execute(query)
        row = cursor.fetchone()
        if row is None:
            raise ValueError(f"Zdroj nenalezen: source_id={source_id}, source_name={source_name}")
        columns = [col[0] for col in cursor.description]
        return dict(zip(columns, row))
    finally:
        conn.close()


# %%
# ------------------------------------------------------------
# CELL 5 – Načtení DataTypeMapping
# ------------------------------------------------------------

def load_type_mappings(source_type_id: int) -> dict:
    """Vrací dict: { source_data_type: target_data_type }"""
    query = f"""
        SELECT source_data_type, target_data_type
        FROM [def].[DataTypeMapping]
        WHERE source_type_id = {source_type_id}
    """
    conn = get_fabric_connection()
    try:
        cursor = conn.cursor()
        cursor.execute(query)
        return {row[0].lower(): row[1] for row in cursor.fetchall()}
    finally:
        conn.close()


# %%
# ------------------------------------------------------------
# CELL 6 – Získání credentials
# ------------------------------------------------------------

def get_default_port(source_type_name: str) -> int:
    defaults = {
        "sqlserver":  1433,
        "postgresql": 5432,
        "oracle":     1521,
        "mysql":      3306,
    }
    return defaults.get(source_type_name.lower(), 1433)


def get_credentials(source_def: dict) -> dict:
    """
    Priorita: Key Vault > connection_json.
    """
    if source_def["key_vault_url"] and source_def["key_vault_secrets_json"]:
        secrets_map = json.loads(source_def["key_vault_secrets_json"])
        kv_url      = source_def["key_vault_url"]
        kv_client   = SecretClient(vault_url=kv_url, credential=InteractiveBrowserCredential())

        credentials = {}
        for key, secret_name in secrets_map.items():
            credentials[key] = kv_client.get_secret(secret_name).value

        credentials.setdefault("port", get_default_port(source_def["source_type_name"]))
        return credentials

    elif source_def["connection_json"]:
        conn = json.loads(source_def["connection_json"])
        conn.setdefault("port", get_default_port(source_def["source_type_name"]))
        return conn

    else:
        raise ValueError(
            f"Zdroj '{source_def['source_name']}' nemá vyplněné "
            f"ani key_vault_url, ani connection_json."
        )


# %%
# ------------------------------------------------------------
# CELL 7 – Sestavení connection stringu (per DB type)
# ------------------------------------------------------------

def build_connection_string(source_type_name: str, credentials: dict, database_name: str) -> str:
    server    = credentials["server"]
    port      = credentials.get("port", get_default_port(source_type_name))
    auth_type = credentials.get("auth_type", "sql").lower()

    match source_type_name.lower():
        case "sqlserver":
            if auth_type == "windows":
                return (
                    f"Driver={{ODBC Driver 18 for SQL Server}};"
                    f"Server={server},{port};"
                    f"Database={database_name};"
                    f"Trusted_Connection=yes;"
                    f"Encrypt=yes;TrustServerCertificate=yes;"
                )
            else:
                return (
                    f"Driver={{ODBC Driver 18 for SQL Server}};"
                    f"Server={server},{port};"
                    f"Database={database_name};"
                    f"UID={credentials['username']};PWD={credentials['password']};"
                    f"Encrypt=yes;TrustServerCertificate=yes;"
                )
        case "postgresql":
            return (
                f"Driver={{PostgreSQL Unicode}};"
                f"Server={server};Port={port};"
                f"Database={database_name};"
                f"UID={credentials['username']};PWD={credentials['password']};"
            )
        case "mysql":
            return (
                f"Driver={{MySQL ODBC 8.0 Unicode Driver}};"
                f"Server={server};Port={port};"
                f"Database={database_name};"
                f"UID={credentials['username']};PWD={credentials['password']};"
            )
        case "oracle":
            return (
                f"Driver={{Oracle 21 ODBC driver}};"
                f"DBQ={server}:{port}/{database_name};"
                f"UID={credentials['username']};PWD={credentials['password']};"
            )
        case _:
            raise ValueError(f"Nepodporovaný typ zdroje: {source_type_name}")


# %%
# ------------------------------------------------------------
# CELL 8 – Introspekční dotazy (per DB type)
# ------------------------------------------------------------

def normalize_name(name: str, is_lowercase: bool) -> str:
    """Normalizuje název objektu/sloupce podle příznaku is_lowercase."""
    return name.lower() if is_lowercase else name


def get_object_query(source_type_name: str, schema: str, objects: list, is_lowercase: bool) -> str:
    obj_list = ", ".join(f"'{normalize_name(o, is_lowercase)}'" for o in objects)

    match source_type_name.lower():
        case "sqlserver" | "postgresql" | "mysql":
            return f"""
                SELECT
                    TABLE_SCHEMA  AS schema_name,
                    TABLE_NAME    AS object_name,
                    TABLE_TYPE    AS object_type
                FROM INFORMATION_SCHEMA.TABLES
                WHERE TABLE_SCHEMA = '{schema}'
                  AND TABLE_NAME IN ({obj_list})
            """
        case "oracle":
            return f"""
                SELECT
                    OWNER       AS schema_name,
                    OBJECT_NAME AS object_name,
                    OBJECT_TYPE AS object_type
                FROM ALL_OBJECTS
                WHERE OWNER = '{schema.upper()}'
                  AND OBJECT_NAME IN ({obj_list.upper()})
                  AND OBJECT_TYPE IN ('TABLE', 'VIEW')
            """
        case _:
            raise ValueError(f"Nepodporovaný typ zdroje: {source_type_name}")


def get_column_query(source_type_name: str, schema: str, objects: list, is_lowercase: bool) -> str:
    obj_list = ", ".join(f"'{normalize_name(o, is_lowercase)}'" for o in objects)

    match source_type_name.lower():
        case "sqlserver":
            return f"""
                SELECT
                    c.TABLE_SCHEMA                      AS schema_name,
                    c.TABLE_NAME                        AS object_name,
                    c.COLUMN_NAME                       AS column_name,
                    c.ORDINAL_POSITION                  AS ordinal_position,
                    c.DATA_TYPE                         AS data_type,
                    c.CHARACTER_MAXIMUM_LENGTH          AS max_length,
                    c.NUMERIC_PRECISION                 AS precision,
                    c.NUMERIC_SCALE                     AS scale,
                    c.IS_NULLABLE                       AS is_nullable,
                    c.COLUMN_DEFAULT                    AS default_value,
                    CASE WHEN pk.COLUMN_NAME IS NOT NULL
                         THEN 1 ELSE 0 END              AS is_primary_key,
                    CAST(ep.value AS NVARCHAR(MAX))     AS column_description
                FROM INFORMATION_SCHEMA.COLUMNS c
                LEFT JOIN (
                    SELECT kcu.TABLE_SCHEMA, kcu.TABLE_NAME, kcu.COLUMN_NAME
                    FROM INFORMATION_SCHEMA.KEY_COLUMN_USAGE    kcu
                    JOIN INFORMATION_SCHEMA.TABLE_CONSTRAINTS   tc
                      ON  tc.CONSTRAINT_NAME = kcu.CONSTRAINT_NAME
                      AND tc.TABLE_SCHEMA    = kcu.TABLE_SCHEMA
                      AND tc.CONSTRAINT_TYPE = 'PRIMARY KEY'
                ) pk
                  ON  pk.TABLE_SCHEMA = c.TABLE_SCHEMA
                  AND pk.TABLE_NAME   = c.TABLE_NAME
                  AND pk.COLUMN_NAME  = c.COLUMN_NAME
                LEFT JOIN sys.extended_properties ep
                  ON  ep.major_id = OBJECT_ID(c.TABLE_SCHEMA + '.' + c.TABLE_NAME)
                  AND ep.minor_id = c.ORDINAL_POSITION
                  AND ep.name     = 'MS_Description'
                  AND ep.class    = 1
                WHERE c.TABLE_SCHEMA = '{schema}'
                  AND c.TABLE_NAME   IN ({obj_list})
                ORDER BY c.TABLE_NAME, c.ORDINAL_POSITION
            """
        case "postgresql":
            return f"""
                SELECT
                    c.table_schema                      AS schema_name,
                    c.table_name                        AS object_name,
                    c.column_name                       AS column_name,
                    c.ordinal_position                  AS ordinal_position,
                    c.data_type                         AS data_type,
                    c.character_maximum_length          AS max_length,
                    c.numeric_precision                 AS precision,
                    c.numeric_scale                     AS scale,
                    c.is_nullable                       AS is_nullable,
                    c.column_default                    AS default_value,
                    CASE WHEN pk.column_name IS NOT NULL
                         THEN 1 ELSE 0 END              AS is_primary_key,
                    pgd.description                     AS column_description
                FROM information_schema.columns c
                LEFT JOIN (
                    SELECT kcu.table_schema, kcu.table_name, kcu.column_name
                    FROM information_schema.key_column_usage    kcu
                    JOIN information_schema.table_constraints   tc
                      ON  tc.constraint_name = kcu.constraint_name
                      AND tc.constraint_type = 'PRIMARY KEY'
                ) pk
                  ON  pk.table_schema = c.table_schema
                  AND pk.table_name   = c.table_name
                  AND pk.column_name  = c.column_name
                LEFT JOIN pg_catalog.pg_statio_all_tables st
                  ON st.schemaname = c.table_schema AND st.relname = c.table_name
                LEFT JOIN pg_catalog.pg_description pgd
                  ON  pgd.objoid    = st.relid
                  AND pgd.objsubid  = c.ordinal_position
                WHERE c.table_schema = '{schema}'
                  AND c.table_name   IN ({obj_list})
                ORDER BY c.table_name, c.ordinal_position
            """
        case _:
            raise ValueError(f"Nepodporovaný typ zdroje: {source_type_name}")


# %%
# ------------------------------------------------------------
# CELL 9 – Sestavení FormattedDataType + aplikace mapování
# ------------------------------------------------------------

def is_empty(val) -> bool:
    return val is None or (isinstance(val, float) and math.isnan(val))


def format_data_type(data_type: str, max_length, precision, scale) -> str:
    dt = data_type.lower()

    if not is_empty(max_length):
        length = "max" if int(max_length) == -1 else str(int(max_length))
        return f"{dt}({length})"

    if not is_empty(precision) and not is_empty(scale):
        return f"{dt}({int(precision)},{int(scale)})"

    if not is_empty(precision):
        return f"{dt}({int(precision)})"

    return dt


def apply_type_mapping(formatted_type: str, raw_type: str, type_mappings: dict) -> str:
    return type_mappings.get(raw_type.lower(), formatted_type)


def enrich_columns(df: pd.DataFrame, type_mappings: dict) -> pd.DataFrame:
    df = df.copy()
    df["formatted_data_type"] = df.apply(
        lambda r: format_data_type(r["data_type"], r.get("max_length"), r.get("precision"), r.get("scale")),
        axis=1,
    )
    df["target_data_type"] = df.apply(
        lambda r: apply_type_mapping(r["formatted_data_type"], r["data_type"], type_mappings),
        axis=1,
    )
    return df


# %%
# ------------------------------------------------------------
# CELL 10 – Pomocná funkce: spuštění dotazu → pandas DataFrame
# ------------------------------------------------------------

def run_query(conn_str: str, query: str) -> pd.DataFrame:
    from sqlalchemy import create_engine, text
    from sqlalchemy.engine import URL

    url = URL.create("mssql+pyodbc", query={"odbc_connect": conn_str})
    engine = create_engine(url)
    with engine.connect() as conn:
        return pd.read_sql(text(query), conn)


# %%
# ------------------------------------------------------------
# CELL 11 – Hlavní orchestrace
# ------------------------------------------------------------

print("\n" + "=" * 60)
print("SPUŠTĚNÍ INTROSPEKCE")
print("=" * 60)

# 1. SourceDefinition
print("[ 1/4 ] Načítám SourceDefinition...")
source_def   = load_source_definition(source_id=source_id, source_name=source_name)
source_type  = source_def["source_type_name"]
is_lowercase = bool(source_def["is_lowercase"])
print(f"        → {source_def['source_name']} | typ: {source_type} | is_lowercase: {is_lowercase}")

# 2. DataTypeMapping
print("[ 2/4 ] Načítám DataTypeMapping...")
type_mappings = load_type_mappings(source_def["source_type_id"])
print(f"        → {len(type_mappings)} mapování načteno")

# 3. Credentials
print("[ 3/4 ] Načítám credentials...")
credentials = get_credentials(source_def)
print(f"        → {credentials['server']}:{credentials.get('port')}")

# 4. Introspekce
print("[ 4/4 ] Spouštím introspekci...")
conn_str   = build_connection_string(source_type, credentials, database_name)
df_objects = run_query(conn_str, get_object_query(source_type, schema_name, object_list, is_lowercase))
df_columns = run_query(conn_str, get_column_query(source_type, schema_name, object_list, is_lowercase))
df_columns = enrich_columns(df_columns, type_mappings)

print(f"        → objektů: {len(df_objects)} | sloupců: {len(df_columns)}")


# %%
# ------------------------------------------------------------
# CELL 12 – Výstupní report introspekce
# ------------------------------------------------------------

print("\n" + "=" * 60)
print("VÝSLEDKY INTROSPEKCE")
print("=" * 60)

objects_found   = [o.lower() for o in df_objects["object_name"].tolist()]
objects_missing = [o for o in object_list if normalize_name(o, is_lowercase) not in objects_found]

if objects_missing:
    print(f"\n⚠  Objekty NENALEZENY ve zdroji:")
    for obj in objects_missing:
        print(f"   - {obj}")

for _, obj_row in df_objects.iterrows():
    obj_name = obj_row["object_name"]
    obj_type = obj_row["object_type"]

    cols        = df_columns[df_columns["object_name"] == obj_name]
    pk_cols     = cols[cols["is_primary_key"] == 1]["column_name"].tolist()
    type_mapped = cols[cols["formatted_data_type"] != cols["target_data_type"]]

    print(f"\n┌─ {obj_row['schema_name']}.{obj_name}  [{obj_type}]")
    print(f"│  Počet sloupců : {len(cols)}")
    if pk_cols:
        print(f"│  Primární klíč : {', '.join(pk_cols)}")
    else:
        if obj_type == "VIEW":
            print(f"│  Primární klíč : ⚠  VIEW – PK není definován, lze doplnit ručně v ColumnDefinitions")
        else:
            print(f"│  Primární klíč : ⚠  PK nenalezen – zkontrolujte zdrojovou tabulku nebo doplňte ručně")

    if not type_mapped.empty:
        print("│  Mapování typů :")
        for _, c in type_mapped.iterrows():
            print(f"│    - {c['column_name']}: {c['formatted_data_type']} → {c['target_data_type']}")

    header = f"{'#':<4} {'Sloupec':<30} {'Typ (zdroj)':<22} {'Typ (target)':<22} {'PK':<4} {'Nullable':<10} Default"
    print(f"│\n│  {header}")
    print(f"│  {'─'*4} {'─'*30} {'─'*22} {'─'*22} {'─'*4} {'─'*10} {'─'*20}")

    for _, col in cols.iterrows():
        nullable = "YES" if str(col["is_nullable"]).upper() in ("YES", "TRUE", "1") else "NO"
        default  = str(col["default_value"])[:20] if pd.notna(col.get("default_value")) else ""
        pk_flag  = "✓" if col["is_primary_key"] == 1 else ""
        print(
            f"│  {col['ordinal_position']:<4} "
            f"{col['column_name']:<30} "
            f"{col['formatted_data_type']:<22} "
            f"{col['target_data_type']:<22} "
            f"{pk_flag:<4} "
            f"{nullable:<10} "
            f"{default}"
        )

    print("└" + "─" * 90)


# %%
# ------------------------------------------------------------
# CELL 13 – Uložení do ObjectDefinitions
# ------------------------------------------------------------

def save_object_definitions(
    df_objects:    pd.DataFrame,
    source_def:    dict,
    database_name: str,
    schema_name:   str,
    is_lowercase:  bool,
) -> dict:
    """
    UPSERT do def.ObjectDefinitions.
    - Nový objekt  → INSERT
    - Existující   → přeskoč, zapiš do reportu
    Vrací: { object_name: 'inserted' | 'exists' }
    """
    target_schema = f"{source_def['short_name']}_{database_name}_{schema_name}".lower()
    results       = {}

    conn = get_fabric_connection(write=True)
    try:
        cursor = conn.cursor()

        for _, obj_row in df_objects.iterrows():
            obj_name        = obj_row["object_name"]
            stored_obj_name = normalize_name(obj_name, is_lowercase)
            stored_tbl_name = normalize_name(obj_name, is_lowercase)

            cursor.execute("""
                SELECT object_id
                FROM [def].[ObjectDefinitions]
                WHERE source_definitions_id = ?
                  AND source_db_name        = ?
                  AND source_schema_name    = ?
                  AND source_table_name     = ?
            """,
                source_def["source_definitions_id"],
                database_name.lower(),
                schema_name.lower(),
                stored_obj_name,
            )
            existing = cursor.fetchone()

            if existing:
                results[obj_name] = "exists"
            else:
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
                        active_flag
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                    source_def["source_definitions_id"],
                    database_name.lower(),
                    schema_name.lower(),
                    stored_obj_name,
                    target_schema,
                    stored_tbl_name,
                    1,
                    "full",
                    1,
                )
                results[obj_name] = "inserted"

    finally:
        conn.close()

    return results


# %%
# ------------------------------------------------------------
# CELL 14 – Spuštění uložení + report ObjectDefinitions
# ------------------------------------------------------------

print("\n" + "=" * 60)
print("UKLÁDÁNÍ – ObjectDefinitions")
print("=" * 60)

obj_results = save_object_definitions(
    df_objects    = df_objects,
    source_def    = source_def,
    database_name = database_name,
    schema_name   = schema_name,
    is_lowercase  = is_lowercase,
)

print(f"\nDEBUG obj_results: {obj_results}")

inserted = [k for k, v in obj_results.items() if v == "inserted"]
existing = [k for k, v in obj_results.items() if v == "exists"]

if inserted:
    target_schema = f"{source_def['short_name']}_{database_name}_{schema_name}".lower()
    print(f"\n✓ Nově vloženo ({len(inserted)}):")
    for obj in inserted:
        print(f"   + {normalize_name(obj, is_lowercase)}  →  {target_schema}.{normalize_name(obj, is_lowercase)}")

if existing:
    print(f"\n⚠  Již existuje, přeskočeno ({len(existing)}):")
    for obj in existing:
        print(f"   ~ {obj}")

if objects_missing:
    print(f"\n✗  Nenalezeno ve zdroji ({len(objects_missing)}):")
    for obj in objects_missing:
        print(f"   - {obj}")


# %%
# ------------------------------------------------------------
# CELL 15 – Uložení do ColumnDefinitions
# ------------------------------------------------------------

INCREMENTAL_COLUMN_NAME = "valid_from"   # case-insensitive detekce


def save_column_definitions(
    df_columns:    pd.DataFrame,
    df_objects:    pd.DataFrame,
    source_def:    dict,
    database_name: str,
    schema_name:   str,
    is_lowercase:  bool,
) -> dict:
    """
    UPSERT do def.ColumnDefinitions.

    Pravidla:
    - Sloupec neexistuje              → INSERT, is_active=1, is_deleted=0
    - Sloupec existuje, is_active=1   → UPDATE technických metadat, is_active beze změny
    - Sloupec existuje, is_active=0   → UPDATE technických metadat, is_active zůstává 0
    - Sloupec chybí ve zdroji         → is_deleted=1, zbytek beze změny
    - Sloupec nalezen, byl is_deleted → is_deleted=0
    """
    results = {}
    conn    = get_fabric_connection(write=True)

    try:
        cursor = conn.cursor()

        for _, obj_row in df_objects.iterrows():
            obj_name        = obj_row["object_name"]
            stored_obj_name = normalize_name(obj_name, is_lowercase)

            # Načti object_id z ObjectDefinitions
            cursor.execute("""
                SELECT object_id
                FROM [def].[ObjectDefinitions]
                WHERE source_definitions_id = ?
                  AND source_db_name        = ?
                  AND source_schema_name    = ?
                  AND source_table_name     = ?
            """,
                source_def["source_definitions_id"],
                database_name.lower(),
                schema_name.lower(),
                stored_obj_name,
            )
            obj_record = cursor.fetchone()
            if obj_record is None:
                print(f"  ⚠  object_id nenalezen pro {obj_name}, přeskakuji.")
                continue
            object_id = obj_record[0]

            # Sloupce ze zdroje pro tento objekt
            src_cols      = df_columns[df_columns["object_name"] == obj_name]
            src_col_names = set(src_cols["column_name"].tolist())

            # Sloupce již uložené v ColumnDefinitions
            cursor.execute("""
                SELECT column_id, source_column_name, is_active, is_deleted
                FROM [def].[ColumnDefinitions]
                WHERE object_id = ?
            """, object_id)
            existing_rows = {
                row[1]: {"column_id": row[0], "is_active": row[2], "is_deleted": row[3]}
                for row in cursor.fetchall()
            }

            stats           = {"inserted": [], "updated": [], "deleted": [], "inactive": []}
            incremental_col = None

            # --- Zpracování sloupců ze zdroje ---
            for _, col in src_cols.iterrows():
                col_name = col["column_name"]

                # Detekce inkrementálního sloupce
                if col_name.lower() == INCREMENTAL_COLUMN_NAME:
                    incremental_col = col_name

                existing = existing_rows.get(col_name)

                vals = {
                    "source_data_type":    col["data_type"],
                    "formatted_data_type": col["formatted_data_type"],
                    "target_data_type":    col["target_data_type"],
                    "ordinal_position":    int(col["ordinal_position"]),
                    "max_length":          None if is_empty(col.get("max_length"))        else int(col["max_length"]),
                    "precision":           None if is_empty(col.get("precision"))         else int(col["precision"]),
                    "scale":               None if is_empty(col.get("scale"))             else int(col["scale"]),
                    "is_nullable":         1 if str(col["is_nullable"]).upper() in ("YES", "TRUE", "1") else 0,
                    "is_primary_key":      int(col["is_primary_key"]),
                    "default_value":       None if pd.isna(col.get("default_value"))      else str(col["default_value"]),
                    "column_description":  None if pd.isna(col.get("column_description")) else str(col["column_description"]),
                    "target_column_name":  normalize_name(col_name, is_lowercase),
                }

                if existing is None:
                    # INSERT – nový sloupec
                    cursor.execute("""
                        INSERT INTO [def].[ColumnDefinitions] (
                            object_id, source_column_name, ordinal_position,
                            source_data_type, formatted_data_type, target_data_type,
                            max_length, precision, scale,
                            is_nullable, is_primary_key, default_value, column_description,
                            target_column_name, is_active, is_deleted
                        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 1, 0)
                    """,
                        object_id, col_name, vals["ordinal_position"],
                        vals["source_data_type"], vals["formatted_data_type"], vals["target_data_type"],
                        vals["max_length"], vals["precision"], vals["scale"],
                        vals["is_nullable"], vals["is_primary_key"],
                        vals["default_value"], vals["column_description"],
                        vals["target_column_name"],
                    )
                    stats["inserted"].append(col_name)

                else:
                    # UPDATE technických metadat – is_active se NEMĚNÍ, is_deleted → 0
                    cursor.execute("""
                        UPDATE [def].[ColumnDefinitions]
                        SET
                            ordinal_position    = ?,
                            source_data_type    = ?,
                            formatted_data_type = ?,
                            target_data_type    = ?,
                            max_length          = ?,
                            precision           = ?,
                            scale               = ?,
                            is_nullable         = ?,
                            default_value       = ?,
                            column_description  = ?,
                            is_deleted          = 0,
                            updated_at          = SYSUTCDATETIME()
                        WHERE column_id = ?
                    """,
                        vals["ordinal_position"],
                        vals["source_data_type"], vals["formatted_data_type"], vals["target_data_type"],
                        vals["max_length"], vals["precision"], vals["scale"],
                        vals["is_nullable"],
                        vals["default_value"], vals["column_description"],
                        existing["column_id"],
                    )
                    stats["updated"].append(col_name)
                    if existing["is_active"] == 0:
                        stats["inactive"].append(col_name)

            # --- Sloupce které zmizely ze zdroje → is_deleted=1 ---
            for col_name, existing in existing_rows.items():
                if col_name not in src_col_names and existing["is_deleted"] == 0:
                    cursor.execute("""
                        UPDATE [def].[ColumnDefinitions]
                        SET is_deleted = 1, updated_at = SYSUTCDATETIME()
                        WHERE column_id = ?
                    """, existing["column_id"])
                    stats["deleted"].append(col_name)

            # --- Inkrementální sloupec → aktualizuj ObjectDefinitions ---
            if incremental_col:
                cursor.execute("""
                    UPDATE [def].[ObjectDefinitions]
                    SET
                        increment_col = ?,
                        write_mode    = 'increment'
                    WHERE object_id = ?
                """, incremental_col, object_id)

            stats["incremental_col"] = incremental_col
            results[obj_name]        = stats

    finally:
        conn.close()

    return results


# %%
# ------------------------------------------------------------
# CELL 16 – Spuštění uložení + report ColumnDefinitions
# ------------------------------------------------------------

print("\n" + "=" * 60)
print("UKLÁDÁNÍ – ColumnDefinitions")
print("=" * 60)

col_results = save_column_definitions(
    df_columns    = df_columns,
    df_objects    = df_objects,
    source_def    = source_def,
    database_name = database_name,
    schema_name   = schema_name,
    is_lowercase  = is_lowercase,
)

for obj_name, stats in col_results.items():
    obj_cols = df_columns[df_columns["object_name"] == obj_name]
    has_pk   = obj_cols["is_primary_key"].any()
    obj_type = df_objects[df_objects["object_name"] == obj_name]["object_type"].values[0]

    print(f"\n┌─ {obj_name}  [{obj_type}]")
    print(f"│  ✓ Nově vloženo   : {len(stats['inserted'])}")
    print(f"│  ↺ Aktualizováno  : {len(stats['updated'])}")

    if not has_pk:
        if obj_type == "VIEW":
            print(f"│  ⚠  VIEW – PK není definován, lze doplnit ručně v ColumnDefinitions")
        else:
            print(f"│  ⚠  Tabulka nemá PK – zkontrolujte zdroj nebo doplňte ručně v ColumnDefinitions")

    if stats["incremental_col"]:
        print(f"│  ⟳ Inkrementální sloupec: {stats['incremental_col']}")
        print(f"│    → write_mode='increment' uloženo do ObjectDefinitions")

    if stats["deleted"]:
        print(f"│  ✗ Smazáno ze zdroje (is_deleted=1):")
        for col in stats["deleted"]:
            print(f"│    - {col}")

    if stats["inactive"]:
        print(f"│  ⚠  Neaktivní sloupce (is_active=0) – metadata aktualizována, is_active ponecháno:")
        for col in stats["inactive"]:
            print(f"│    - {col}")

    print("└" + "─" * 50)

print("\n✓ Hotovo.")