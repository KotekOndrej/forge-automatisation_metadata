import os
import importlib.util
from pathlib import Path

from config.shared import (
    FABRIC_SQL_ENDPOINT,
    FABRIC_SQL_DATABASE,
    KEY_VAULT_URL,
    AZURE_TENANT_ID,
    DBT_TARGETS,
    INCREMENTAL_COLUMN_CANDIDATES,
    WRITE_MODES,
)

# LOCAL_REPO_PATHS se načítá lazy (až když je reálně potřeba dbt target),
# aby metadata-only běhy (--generators metadata) nevyžadovaly žádný local config.
_local_repo_paths_cache = None


def _user_config_dir() -> Path:
    """
    Per-user adresář s local.py.
    Override přes env FORGE_CONFIG_DIR, jinak %USERPROFILE%\\.forge (~/.forge).
    """
    override = os.environ.get("FORGE_CONFIG_DIR")
    if override:
        return Path(override)
    return Path.home() / ".forge"


def _load_local_repo_paths() -> dict:
    """
    Vrátí LOCAL_REPO_PATHS s tímto pořadím rozlišení:
      1) per-user override:  <FORGE_CONFIG_DIR | %USERPROFILE%\\.forge>\\local.py
      2) packaged fallback:  config/local.py  (pro dev working clone)
    Výsledek se cachuje – soubor se čte jen jednou za běh.
    """
    global _local_repo_paths_cache
    if _local_repo_paths_cache is not None:
        return _local_repo_paths_cache

    # 1) per-user override (centrální instalace – každý uživatel má svůj soubor)
    user_cfg = _user_config_dir() / "local.py"
    if user_cfg.exists():
        spec = importlib.util.spec_from_file_location("forge_user_local", user_cfg)
        mod = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(mod)
        if not hasattr(mod, "LOCAL_REPO_PATHS"):
            raise RuntimeError(
                f"{user_cfg} neobsahuje LOCAL_REPO_PATHS. "
                f"Oprav soubor podle config/local.py.example."
            )
        _local_repo_paths_cache = mod.LOCAL_REPO_PATHS
        return _local_repo_paths_cache

    # 2) packaged fallback (dev working clone, kde leží config/local.py)
    try:
        from config.local import LOCAL_REPO_PATHS
    except ImportError as e:
        raise RuntimeError(
            f"Nenalezen žádný local config s LOCAL_REPO_PATHS.\n"
            f"  • Centrální instalace: spusť 'forge init' (vytvoří {user_cfg}) "
            f"a uprav LOCAL_REPO_PATHS.\n"
            f"  • Dev clone: zkopíruj config/local.py.example → config/local.py."
        ) from e
    _local_repo_paths_cache = LOCAL_REPO_PATHS
    return _local_repo_paths_cache


def get_target_config(target: str) -> dict:
    """
    Vrátí kompletní konfiguraci targetu (repo_url, branch, local_path).
    Vyhodí jasnou chybu pokud target není v shared.DBT_TARGETS
    nebo nemá vyplněnou lokální cestu v LOCAL_REPO_PATHS.
    """
    if target not in DBT_TARGETS:
        raise ValueError(
            f"Neznámý target: '{target}'. Dostupné v config/shared.py: "
            f"{list(DBT_TARGETS.keys())}"
        )
    local_repo_paths = _load_local_repo_paths()
    if target not in local_repo_paths:
        raise ValueError(
            f"Target '{target}' nemá vyplněnou lokální cestu v LOCAL_REPO_PATHS. "
            f"Přidej záznam do {_user_config_dir() / 'local.py'} (nebo config/local.py)."
        )
    return {
        **DBT_TARGETS[target],
        "local_path": local_repo_paths[target],
    }
