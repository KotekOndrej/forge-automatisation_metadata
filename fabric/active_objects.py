from typing import Optional

from fabric.connection import get_fabric_connection


def load_active_object_groups(
    source_id: int,
    database:  Optional[str] = None,
    schema:    Optional[str] = None,
) -> list[tuple[str, str, list[str]]]:
    """
    Vrátí aktivní objekty z def.ObjectDefinitions sgrupované po (db, schema).

    Slouží jako vstup pro --all-active režim: místo --objects z CLI bere
    autoritativní seznam toho, co je v def.ObjectDefinitions s active_flag=1.

    Filtry:
      - source_definitions_id = source_id  (povinné, --all-active se nepřechází
        přes hranici jednoho zdroje)
      - active_flag = 1                    (vynuceno vždy)
      - database, pokud zadáno              (case-insensitive)
      - schema, pokud zadáno                (case-insensitive)

    None v `database` nebo `schema` = wildcard přes daný rozměr.

    Vrací: seznam (db, schema, [source_table_names]) seřazený po (db, schema, table).
           Prázdný list = nic aktivního v daném scope.
    """
    sql = """
        SELECT source_db_name, source_schema_name, source_table_name
        FROM [def].[ObjectDefinitions]
        WHERE source_definitions_id = ?
          AND active_flag = 1
    """
    params: list = [source_id]
    if database:
        sql += " AND LOWER(source_db_name) = LOWER(?)"
        params.append(database)
    if schema:
        sql += " AND LOWER(source_schema_name) = LOWER(?)"
        params.append(schema)
    sql += " ORDER BY source_db_name, source_schema_name, source_table_name"

    conn = get_fabric_connection()
    try:
        cursor = conn.cursor()
        cursor.execute(sql, *params)
        rows = cursor.fetchall()
    finally:
        conn.close()

    # Grupování (zachovává pořadí z ORDER BY)
    groups: list[tuple[str, str, list[str]]] = []
    current_key: tuple[str, str] | None = None
    current_tables: list[str] = []
    for db, sch, tbl in rows:
        key = (db, sch)
        if key != current_key:
            if current_key is not None:
                groups.append((current_key[0], current_key[1], current_tables))
            current_key    = key
            current_tables = []
        current_tables.append(tbl)
    if current_key is not None:
        groups.append((current_key[0], current_key[1], current_tables))
    return groups
