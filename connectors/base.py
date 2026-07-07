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

    def list_objects(self, conn_str: str, schema: str, objects: list, is_lowercase: bool) -> pd.DataFrame:
        """
        Vrátí DataFrame objektů se sloupci (object_name, object_type).

        Default = introspekce přes get_object_query + run_query (chování on-prem SQL
        zdrojů). Lakehouse connector to přepíše: objekty, které v INFORMATION_SCHEMA
        ještě nejsou (data nenalodována), doplní jako předregistrace (object_type=None),
        aby je ObjectGenerator založil a bucket/ingest mohl běžet.
        """
        return self.run_query(conn_str, self.get_object_query(schema, objects, is_lowercase))