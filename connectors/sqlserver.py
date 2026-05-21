from connectors.base import BaseConnector


class SqlServerConnector(BaseConnector):

    @property
    def default_port(self) -> int:
        return 1433

    def build_connection_string(self, credentials: dict, database_name: str) -> str:
        server    = credentials["server"]
        port      = credentials.get("port", self.default_port)
        auth_type = credentials.get("auth_type", "sql").lower()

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

    def get_object_query(self, schema: str, objects: list, is_lowercase: bool) -> str:
        from utils.type_formatter import normalize_name
        obj_list = ", ".join(f"'{normalize_name(o, is_lowercase)}'" for o in objects)

        return f"""
            SELECT
                TABLE_SCHEMA  AS schema_name,
                TABLE_NAME    AS object_name,
                TABLE_TYPE    AS object_type
            FROM INFORMATION_SCHEMA.TABLES
            WHERE TABLE_SCHEMA = '{schema}'
              AND TABLE_NAME IN ({obj_list})
        """

    def get_column_query(self, schema: str, objects: list, is_lowercase: bool) -> str:
        from utils.type_formatter import normalize_name
        obj_list = ", ".join(f"'{normalize_name(o, is_lowercase)}'" for o in objects)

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