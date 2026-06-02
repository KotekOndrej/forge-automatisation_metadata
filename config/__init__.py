from config.shared import (
    FABRIC_SQL_ENDPOINT,
    FABRIC_SQL_DATABASE,
    KEY_VAULT_URL,
    AZURE_TENANT_ID,
    DBT_TARGETS,
)

try:
    from config.local import LOCAL_REPO_PATHS
except ImportError as e:
    raise RuntimeError(
        "config/local.py neexistuje. Zkopíruj config/local.py.example → "
        "config/local.py a uprav LOCAL_REPO_PATHS."
    ) from e


def get_target_config(target: str) -> dict:
    """
    Vrátí kompletní konfiguraci targetu (repo_url, branch, local_path).
    Vyhodí jasnou chybu pokud target není v shared.DBT_TARGETS
    nebo nemá vyplněnou lokální cestu v local.LOCAL_REPO_PATHS.
    """
    if target not in DBT_TARGETS:
        raise ValueError(
            f"Neznámý target: '{target}'. Dostupné v config/shared.py: "
            f"{list(DBT_TARGETS.keys())}"
        )
    if target not in LOCAL_REPO_PATHS:
        raise ValueError(
            f"Target '{target}' nemá vyplněnou lokální cestu v config/local.py. "
            f"Přidej záznam do LOCAL_REPO_PATHS."
        )
    return {
        **DBT_TARGETS[target],
        "local_path": LOCAL_REPO_PATHS[target],
    }
