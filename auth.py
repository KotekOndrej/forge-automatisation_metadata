# ============================================================
# Sdílená autentizace – jeden token pro Fabric i Git
# ============================================================
from azure.identity import (
    AzureCliCredential,
    ChainedTokenCredential,
    InteractiveBrowserCredential,
)
from azure.core.credentials import AccessToken, TokenCredential
import time

from config import AZURE_TENANT_ID

# Scopes
FABRIC_SCOPE   = "https://database.windows.net/.default"
DEVOPS_SCOPE   = "499b84ac-1321-427f-aa17-267ca6975798/.default"

# Singleton
_credential: TokenCredential = None
_tokens: dict[str, AccessToken] = {}


def get_credential() -> TokenCredential:
    """
    Vrátí sdílenou credential.
    1) AzureCliCredential – po `az login` drží ~90 dní bez interakce.
    2) InteractiveBrowserCredential – fallback, když uživatel není přihlášen v az CLI.
       tenant_id pinned na firemní tenant, aby přihlášení neskončilo v jiném
       (osobním/guest) tenantu uživatele.
    """
    global _credential
    if _credential is None:
        _credential = ChainedTokenCredential(
            AzureCliCredential(),
            InteractiveBrowserCredential(tenant_id=AZURE_TENANT_ID),
        )
    return _credential


def get_token(scope: str) -> str:
    """
    Vrátí platný token pro daný scope.
    Token se cachuje a obnoví se automaticky pokud vyprší za méně než 5 minut.
    """
    global _tokens
    token = _tokens.get(scope)
    if token is None or token.expires_on - time.time() < 300:
        _tokens[scope] = get_credential().get_token(scope)
    return _tokens[scope].token


def get_fabric_token() -> str:
    """Token pro připojení k Fabric SQL DB."""
    return get_token(FABRIC_SCOPE)


def get_devops_token() -> str:
    """Token pro připojení k Azure DevOps / Git."""
    return get_token(DEVOPS_SCOPE)