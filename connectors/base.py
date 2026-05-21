from abc import ABC, abstractmethod
import pandas as pd


class BaseConnector(ABC):
    """
    Abstraktní třída pro připojení k zdrojové databázi.
    Každý nový zdroj musí implementovat tyto metody.
    """

    @property
    @abstractmethod
    def default_port(self) -> int:
        """Výchozí port pro daný typ DB."""
        ...

    @abstractmethod
    def build_connection_string(self, credentials: dict, database_name: str) -> str:
        """Sestaví pyodbc connection string."""
        ...

    @abstractmethod
    def get_object_query(self, schema: str, objects: list, is_lowercase: bool) -> str:
        """SQL dotaz pro introspekci objektů (tabulky/views)."""
        ...

    @abstractmethod
    def get_column_query(self, schema: str, objects: list, is_lowercase: bool) -> str:
        """SQL dotaz pro introspekci sloupců včetně PK a popisků."""
        ...

    def run_query(self, conn_str: str, query: str) -> pd.DataFrame:
        """
        Spustí dotaz přes SQLAlchemy a vrátí pandas DataFrame.
        Společná implementace pro všechny konektory.
        """
        from sqlalchemy import create_engine, text
        from sqlalchemy.engine import URL

        url = URL.create("mssql+pyodbc", query={"odbc_connect": conn_str})
        engine = create_engine(url)
        with engine.connect() as conn:
            return pd.read_sql(text(query), conn)