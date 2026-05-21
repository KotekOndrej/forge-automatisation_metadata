import struct
import time
import pyodbc
from auth import get_fabric_token

# ============================================================
# Fabric SQL DB konfigurace
# ============================================================
FABRIC_SQL_DB_ENDPOINT = "rdtlpqrjbtvexhmk4sv32b4glq-qysahmaffdsedi4uui6rtdz3y4.database.fabric.microsoft.com"
FABRIC_SQL_DATABASE    = "DB_Config-830a99cc-608b-4790-8a61-1768534b2b83"


def get_fabric_connection(write: bool = False, retries: int = 3, delay: int = 10) -> pyodbc.Connection:
    """
    Připojení k Fabric SQL DB přes Azure AD token.
    Token je sdílený s Git autentizací přes auth.py.

    write=False → čtení
    write=True  → zápis (autocommit=True)
    """
    last_error = None
    for attempt in range(1, retries + 1):
        try:
            token        = get_fabric_token()
            token_bytes  = token.encode("utf-16-le")
            token_struct = struct.pack(f"<I{len(token_bytes)}s", len(token_bytes), token_bytes)

            conn_str = (
                f"Driver={{ODBC Driver 18 for SQL Server}};"
                f"Server=tcp:{FABRIC_SQL_DB_ENDPOINT},1433;"
                f"Database={FABRIC_SQL_DATABASE};"
                f"Encrypt=yes;TrustServerCertificate=no;"
                f"Connection Timeout=30;"
            )
            conn = pyodbc.connect(conn_str, attrs_before={1256: token_struct})
            if write:
                conn.autocommit = True
            return conn

        except pyodbc.OperationalError as e:
            last_error = e
            print(f"  ⚠  Připojení selhalo (pokus {attempt}/{retries}), čekám {delay}s...")
            if attempt < retries:
                time.sleep(delay)

    raise last_error