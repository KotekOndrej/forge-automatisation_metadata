import json
from fabric.connection import get_fabric_connection


def load_source_definition(source_id: int = None, source_name: str = None) -> dict:
    """
    Načte záznam z def.SourceDefinitions + def.SourceType.
    Povinné: source_id nebo source_name.
    """
    if source_id is not None:
        where_clause = f"sd.source_definitions_id = {source_id}"
    elif source_name is not None:
        where_clause = f"sd.source_name = '{source_name}'"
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
        cursor.execute(query)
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
    Vrací dict: { source_data_type: target_data_type }
    """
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


def get_credentials(source_def: dict) -> dict:
    """
    Načte credentials z Key Vaultu nebo z connection_json.
    Priorita: Key Vault > connection_json.
    """
    if source_def["key_vault_url"] and source_def["key_vault_secrets_json"]:
        from azure.identity         import InteractiveBrowserCredential
        from azure.keyvault.secrets import SecretClient

        secrets_map = json.loads(source_def["key_vault_secrets_json"])
        kv_url      = source_def["key_vault_url"]
        kv_client   = SecretClient(vault_url=kv_url, credential=InteractiveBrowserCredential())

        credentials = {}
        for key, secret_name in secrets_map.items():
            credentials[key] = kv_client.get_secret(secret_name).value

        credentials.setdefault("port", _default_port(source_def["source_type_name"]))
        return credentials

    elif source_def["connection_json"]:
        conn = json.loads(source_def["connection_json"])
        conn.setdefault("port", _default_port(source_def["source_type_name"]))
        return conn

    else:
        raise ValueError(
            f"Zdroj '{source_def['source_name']}' nemá vyplněné "
            f"ani key_vault_url, ani connection_json."
        )


def _default_port(source_type_name: str) -> int:
    defaults = {
        "sqlserver":  1433,
        "postgresql": 5432,
        "oracle":     1521,
        "mysql":      3306,
    }
    return defaults.get(source_type_name.lower(), 1433)