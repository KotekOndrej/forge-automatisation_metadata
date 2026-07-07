import struct

import pandas as pd
import pyodbc

from connectors.base import BaseConnector
from auth import get_fabric_token
from utils.type_formatter import normalize_name


class LakehouseRawConnector(BaseConnector):
    """
    Introspekce Fabric Lakehouse SQL analytics endpointu (LH_Raw) přes AAD token.

    Pro API/REST_API zdroje: data landují do Lakehouse až ingestem (Copy Activity).
    Než dorazí, INFORMATION_SCHEMA je prázdné — `list_objects()` proto chybějící
    endpointy doplní jako PŘEDREGISTRACE (object_type=None), aby je ObjectGenerator
    založil a bucket/ingest pipeline mohly běžet. Po nalodování dat re-run metadat
    vrátí reálné tabulky + sloupce a předregistrace se doplní.

    `credentials` = parsovaný connection_json:
      {sql_endpoint, lakehouse_database, lakehouse_schema, endpoints}.
    Připojení přes stejný AAD token jako Fabric SQL (get_fabric_token), žádné KV/heslo.
    """

    @property
    def default_port(self) -> int:
        return 1433

    def build_connection_string(self, credentials: dict, database_name: str) -> str:
        server = credentials["sql_endpoint"]
        db     = credentials.get("lakehouse_database") or database_name
        return (
            f"Driver={{ODBC Driver 18 for SQL Server}};"
            f"Server=tcp:{server},1433;"
            f"Database={db};"
            f"Encrypt=yes;TrustServerCertificate=no;"
            f"Connection Timeout=30;"
        )

    def run_query(self, conn_str: str, query: str) -> pd.DataFrame:
        """Override – Lakehouse SQL endpoint autentizuje AAD tokenem (attrs_before)."""
        token        = get_fabric_token()
        token_bytes  = token.encode("utf-16-le")
        token_struct = struct.pack(f"<I{len(token_bytes)}s", len(token_bytes), token_bytes)
        conn = pyodbc.connect(conn_str, attrs_before={1256: token_struct})
        try:
            cursor = conn.cursor()
            cursor.execute(query)
            cols = [c[0] for c in cursor.description]
            rows = cursor.fetchall()
            return pd.DataFrame([tuple(r) for r in rows], columns=cols)
        finally:
            conn.close()

    def get_object_query(self, schema: str, objects: list, is_lowercase: bool) -> str:
        obj_list = ", ".join(f"'{normalize_name(o, is_lowercase)}'" for o in objects)
        return f"""
            SELECT TABLE_SCHEMA AS schema_name,
                   TABLE_NAME   AS object_name,
                   TABLE_TYPE   AS object_type
            FROM INFORMATION_SCHEMA.TABLES
            WHERE TABLE_SCHEMA = '{schema}'
              AND TABLE_NAME IN ({obj_list})
        """

    def get_column_query(self, schema: str, objects: list, is_lowercase: bool) -> str:
        # Lakehouse SQL endpoint = T-SQL s INFORMATION_SCHEMA. PK constrainty a
        # extended_properties tam typicky nejsou → is_primary_key=0, description NULL.
        obj_list = ", ".join(f"'{normalize_name(o, is_lowercase)}'" for o in objects)
        return f"""
            SELECT c.TABLE_SCHEMA               AS schema_name,
                   c.TABLE_NAME                 AS object_name,
                   c.COLUMN_NAME                AS column_name,
                   c.ORDINAL_POSITION           AS ordinal_position,
                   c.DATA_TYPE                  AS data_type,
                   c.CHARACTER_MAXIMUM_LENGTH   AS max_length,
                   c.NUMERIC_PRECISION          AS precision,
                   c.NUMERIC_SCALE              AS scale,
                   c.IS_NULLABLE                AS is_nullable,
                   c.COLUMN_DEFAULT             AS default_value,
                   0                            AS is_primary_key,
                   CAST(NULL AS NVARCHAR(MAX))  AS column_description
            FROM INFORMATION_SCHEMA.COLUMNS c
            WHERE c.TABLE_SCHEMA = '{schema}'
              AND c.TABLE_NAME IN ({obj_list})
            ORDER BY c.TABLE_NAME, c.ORDINAL_POSITION
        """

    def list_objects(self, conn_str: str, schema: str, objects: list, is_lowercase: bool) -> pd.DataFrame:
        """
        Objekty z INFORMATION_SCHEMA + předregistrace pro ty, které tam ještě nejsou.
        """
        found = self.run_query(conn_str, self.get_object_query(schema, objects, is_lowercase))
        found_lower = set(found["object_name"].str.lower().tolist()) if not found.empty else set()

        rows = found.to_dict("records") if not found.empty else []
        for o in objects:
            name = normalize_name(o, is_lowercase)
            if name.lower() not in found_lower:
                # Předregistrace – data ještě nenalodovaná (object_type doplní re-run po ingestu).
                rows.append({"schema_name": schema, "object_name": name, "object_type": None})

        return pd.DataFrame(rows, columns=["schema_name", "object_name", "object_type"])
