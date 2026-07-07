import json
from fabric.connection import get_fabric_connection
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


def load_type_mappings(source_type_id: int) -> dict:
    """
    Načte záznamy z def.DataTypeMapping.
    Vrací dict: { source_data_type: {"target": target_data_type, "use_precision": int} }
    use_precision=1 → zachovat délku/přesnost ze zdroje (default)
    use_precision=0 → použít jen cílový typ bez přesnosti (např. int → bigint, ne bigint(10,0))
    """
    query = """
        SELECT source_data_type, target_data_type, use_precision
        FROM [def].[DataTypeMapping]
        WHERE source_type_id = ?
    """
    conn = get_fabric_connection()
    try:
        cursor = conn.cursor()
        cursor.execute(query, source_type_id)
        return {
            row[0].lower(): {"target": row[1], "use_precision": int(row[2])}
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
