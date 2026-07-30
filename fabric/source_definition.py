import json
from fabric.connection import get_fabric_connection
from utils.naming import bronze_target_schema
from vault import get_secret


def load_source_definition(source_id: int = None, source_name: str = None) -> dict:
    """
    Načte záznam z def.SourceDefinitions + def.SourceType.
    Povinné: source_id nebo source_name.
    """
    if source_id is not None:
        where_clause = "sd.source_definitions_id = ?"
        params = (source_id,)
    elif source_name is not None:
        where_clause = "sd.source_name = ?"
        params = (source_name,)
    else:
        raise ValueError("Zadej source_id nebo source_name.")

    query = f"""
        SELECT
            sd.source_definitions_id,
            sd.source_name,
            sd.short_name,
            sd.format_type,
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
        cursor.execute(query, *params)
        row = cursor.fetchone()
        if row is None:
            raise ValueError(f"Zdroj nenalezen: source_id={source_id}, source_name={source_name}")
        columns = [col[0] for col in cursor.description]
        return dict(zip(columns, row))
    finally:
        conn.close()


def is_lakehouse(source_def: dict) -> bool:
    """
    True pro zdroje, které se introspektují z Fabric Lakehouse SQL endpointu
    (data landují až ingestem – typicky API/REST_API). Řídí se `format_type`:
    cokoli jiného než 'SQL'/'ADLS2'/NULL je Lakehouse režim.

    POZOR: 'ADLS2' NENÍ lakehouse – čte se z blob storage (JSON metadata), ne ze
    SQL endpointu, má vlastní konektor a scope z CLI (viz is_adls).
    """
    fmt = (source_def.get("format_type") or "SQL").upper()
    return fmt not in ("SQL", "ADLS2")


def is_adls(source_def: dict) -> bool:
    """
    True pro zdroje čtené z Azure ADLS2 (blob storage) – `format_type='ADLS2'`.
    Metadata (struktura/typy/PK) se čtou z JSON sidecaru, ne ze SQL. Vlastní
    konektor (AdlsConnector) + SPN z Key Vaultu + scope (systém/složka/tabulka)
    z CLI (--database/--schema/--objects). Datasphere-specifika řeší format handler
    zvolený podle connection_json.metadata_format.
    """
    return (source_def.get("format_type") or "").upper() == "ADLS2"


def resolve_target_schema(source_def: dict, database: str, schema: str) -> str:
    """
    Cílové schéma v LH_Raw – kam ingest lodí a odkud čte dbt source.

    - SQL / ADLS(S4) zdroj: konvence {short_name}_{db}_{schema} (lowercase).
      S4 je metadata-driven (--database=qs4, --schema=c_300) → s4_qs4_c_300 genericky.
    - Lakehouse/API zdroj: přímo `schema` (= lakehouse_schema po resolvnutí v main.py);
      data žijí v LH_Raw.<lakehouse_schema>, konvence {short}_{db}_{schema} se nepoužívá.
    """
    if is_lakehouse(source_def):
        return schema.lower()
    return bronze_target_schema(source_def["short_name"], database, schema)


def load_type_mappings(source_type_id: int, target_layer: str = "bronze") -> dict:
    """
    Načte záznamy z def.DataTypeMapping pro daný zdroj a CÍLOVOU VRSTVU.
    Vrací dict:
      { source_data_type: {"target", "use_precision", "length_multiplier",
                           "length_offset", "max_length_cap", "default_length"} }

    target_layer='bronze' (default) → T-SQL typy pro Fabric Warehouse (čte forge/contract).
    target_layer='raw'              → Spark/Delta typy pro LH_Raw (referenční, forge nečte).

    Filtr na target_layer je NUTNÝ: zdroje s bronze i raw řádky (např. sap_hana) mají
    stejný source_data_type ve dvou vrstvách – bez filtru by se klíče v dictu přepsaly.

    length_* sloupce (mohou být NULL) řídí transformaci jednotek délky v apply_type_mapping
    (SAP HANA znaky → Fabric byty). Pro zdroje bez nich (SQL Server) jsou NULL → beze změny.
    """
    query = """
        SELECT source_data_type, target_data_type, use_precision,
               length_multiplier, length_offset, max_length_cap, default_length
        FROM [def].[DataTypeMapping]
        WHERE source_type_id = ? AND target_layer = ?
    """
    conn = get_fabric_connection()
    try:
        cursor = conn.cursor()
        cursor.execute(query, source_type_id, target_layer)
        return {
            row[0].lower(): {
                "target":            row[1],
                "use_precision":     int(row[2]),
                "length_multiplier": row[3],
                "length_offset":     row[4],
                "max_length_cap":    row[5],
                "default_length":    row[6],
            }
            for row in cursor.fetchall()
        }
    finally:
        conn.close()


def get_credentials(source_def: dict) -> dict:
    """
    KV-only: server/port/auth_type čteno z connection_json (non-secret),
    secrets (username, password) z Key Vaultu podle key_vault_secrets_json.

    Pro auth_type='windows' se KV přeskočí – Trusted Connection.

    key_vault_url v záznamu (volitelný) přebíjí defaultní centrální vault.
    """
    if not source_def.get("connection_json"):
        raise ValueError(
            f"Zdroj '{source_def['source_name']}' nemá connection_json "
            f"(očekává se {{server, port, auth_type}})."
        )
    conn = json.loads(source_def["connection_json"])

    # ADLS2 zdroje (SAP S4 / Datasphere): connection_json drží JEN public věci
    # {metadata_format, storage_account, container, folders, metadata_filename}.
    # SPN secrety (tenant_id/client_id/client_secret) se – stejně jako u SQL zdroje –
    # resolvují z Key Vaultu podle key_vault_secrets_json {field: secret_name} a
    # key_vault_url; hotové hodnoty předáme konektoru pod conn["spn"]. MUSÍ být před
    # is_lakehouse (které by spadlo na chybějící sql_endpoint).
    if is_adls(source_def):
        if not conn.get("storage_account") or not conn.get("container"):
            raise ValueError(
                f"ADLS zdroj '{source_def['source_name']}' musí mít v connection_json "
                f"vyplněné 'storage_account' a 'container'."
            )
        if not source_def.get("key_vault_secrets_json"):
            raise ValueError(
                f"ADLS zdroj '{source_def['source_name']}' nemá key_vault_secrets_json. "
                f"Vyplň SPN mapping {{field: secret_name}}, např. "
                f'{{"tenant_id":"...","client_id":"...","client_secret":"..."}}.'
            )
        spn_map = json.loads(source_def["key_vault_secrets_json"])
        kv_url  = source_def.get("key_vault_url")   # None → default z config.shared
        conn["spn"] = {field: get_secret(name, vault_url=kv_url) for field, name in spn_map.items()}
        return conn

    # API/Lakehouse zdroje: connection_json drží {sql_endpoint, lakehouse_database,
    # lakehouse_schema, endpoints}. Připojení jde přes AAD token (LakehouseRawConnector),
    # žádné KV/heslo, žádný server/port. Vrátíme parsovaný connection_json beze změny.
    if is_lakehouse(source_def):
        if not conn.get("sql_endpoint") or not conn.get("lakehouse_database"):
            raise ValueError(
                f"API zdroj '{source_def['source_name']}' musí mít v connection_json "
                f"vyplněné 'sql_endpoint' a 'lakehouse_database'."
            )
        return conn

    # Bezpečnostní pojistka – heslo nikdy nesmí být v plain textu v DB
    if "password" in conn or "pwd" in conn:
        raise ValueError(
            f"connection_json zdroje '{source_def['source_name']}' obsahuje "
            f"password – odstraň a přesuň do Key Vaultu, mapping do "
            f"key_vault_secrets_json."
        )

    auth_type = (conn.get("auth_type") or "sql").lower()

    # Windows auth = Trusted Connection, žádné credentials z KV netřeba
    if auth_type != "windows":
        if not source_def.get("key_vault_secrets_json"):
            raise ValueError(
                f"Zdroj '{source_def['source_name']}' (auth_type='{auth_type}') "
                f"nemá vyplněný key_vault_secrets_json. Vyplň mapping "
                f"{{field: secret_name}}, např. "
                f'{{"username":"...","password":"..."}}.'
            )
        secrets_map = json.loads(source_def["key_vault_secrets_json"])
        kv_url      = source_def.get("key_vault_url")  # None = default z config
        for field, secret_name in secrets_map.items():
            conn[field] = get_secret(secret_name, vault_url=kv_url)

    conn.setdefault("port", _default_port(source_def["source_type_name"]))
    return conn


def _default_port(source_type_name: str) -> int:
    defaults = {
        "sqlserver":  1433,
        "postgresql": 5432,
        "oracle":     1521,
        "mysql":      3306,
    }
    return defaults.get(source_type_name.lower(), 1433)
