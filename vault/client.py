# ============================================================
# Azure Key Vault klient – singleton, sdílí credential s auth.py
# ============================================================
from azure.keyvault.secrets import SecretClient

from auth import get_credential
from config import KEY_VAULT_URL


_clients: dict[str, SecretClient] = {}


def get_secret_client(vault_url: str = None) -> SecretClient:
    """
    Vrátí SecretClient pro daný vault. Cachuje per vault URL,
    takže opakované volání pro stejný vault nevytváří nové klienty.

    vault_url=None → použije se KEY_VAULT_URL z config.shared.
    """
    url = vault_url or KEY_VAULT_URL
    if url not in _clients:
        _clients[url] = SecretClient(vault_url=url, credential=get_credential())
    return _clients[url]


def get_secret(secret_name: str, vault_url: str = None) -> str:
    """
    Vrátí hodnotu secretu z Key Vaultu.
    Pokud secret neexistuje, propustí původní výjimku azure SDK
    (ResourceNotFoundError) – zachovává plnou diagnostiku.
    """
    return get_secret_client(vault_url).get_secret(secret_name).value
