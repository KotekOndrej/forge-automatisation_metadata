from connectors.base import BaseConnector
from connectors.sqlserver import SqlServerConnector
from connectors.lakehouse_raw import LakehouseRawConnector


CONNECTOR_MAP: dict[str, type[BaseConnector]] = {
    "sqlserver":  SqlServerConnector,
    "lakehouse":  LakehouseRawConnector,   # Fabric Lakehouse (API/REST_API zdroje)
    # "postgresql": PostgreSqlConnector,   ← přidat až bude potřeba
    # "oracle":     OracleConnector,
    # "mysql":      MySqlConnector,
}


def get_connector(source_type_name: str) -> BaseConnector:
    """
    Vrátí instanci správného konektoru podle source_type_name.
    Při přidání nového zdroje stačí přidat záznam do CONNECTOR_MAP.
    """
    connector_class = CONNECTOR_MAP.get(source_type_name.lower())
    if connector_class is None:
        raise ValueError(
            f"Nepodporovaný typ zdroje: '{source_type_name}'. "
            f"Dostupné: {list(CONNECTOR_MAP.keys())}"
        )
    return connector_class()