import os
import subprocess
from auth import get_devops_token
from git.config import REPO_URL, LOCAL_REPO_PATH, GIT_BRANCH


def _build_authenticated_url() -> str:
    """
    Sestaví URL s AAD tokenem pro autentizaci do Azure DevOps.
    Token je sdílený s Fabric autentizací přes auth.py.
    """
    token = get_devops_token()

    if "://" not in REPO_URL:
        raise ValueError(f"Neplatné REPO_URL: {REPO_URL}")

    protocol, rest = REPO_URL.split("://", 1)

    # Odstraň případný existující username z URL
    if "@" in rest:
        rest = rest.split("@", 1)[1]

    return f"{protocol}://:{token}@{rest}"


def _run(cmd: list, cwd: str = None) -> str:
    """Spustí git příkaz a vrátí stdout. Vyhodí RuntimeError při chybě."""
    result = subprocess.run(
        cmd,
        cwd            = cwd,
        capture_output = True,
        text           = True,
    )
    if result.returncode != 0:
        raise RuntimeError(
            f"Git příkaz selhal: {' '.join(cmd)}\n"
            f"stderr: {result.stderr.strip()}"
        )
    return result.stdout.strip()


def pull_or_clone() -> str:
    """
    Pokud lokální repozitář existuje → git pull.
    Pokud neexistuje → git clone.
    Vrací lokální cestu repozitáře.
    """
    auth_url = _build_authenticated_url()

    if os.path.exists(os.path.join(LOCAL_REPO_PATH, ".git")):
        print(f"  → Repozitář nalezen: {LOCAL_REPO_PATH}")
        print(f"  → Spouštím git pull (branch: {GIT_BRANCH})...")
        _run(["git", "checkout", GIT_BRANCH], cwd=LOCAL_REPO_PATH)
        _run(["git", "pull", auth_url, GIT_BRANCH], cwd=LOCAL_REPO_PATH)
        print(f"  ✓ Pull dokončen.")
    else:
        print(f"  → Repozitář nenalezen, spouštím git clone...")
        print(f"  → Cíl: {LOCAL_REPO_PATH}")
        os.makedirs(LOCAL_REPO_PATH, exist_ok=True)
        _run(["git", "clone", "--branch", GIT_BRANCH, auth_url, LOCAL_REPO_PATH])
        print(f"  ✓ Clone dokončen.")

    return LOCAL_REPO_PATH


def commit_and_push(commit_message: str) -> None:
    """
    Přidá všechny změny, vytvoří commit a pushne do main.
    Pokud nejsou žádné změny, informuje uživatele a přeskočí.
    """
    auth_url = _build_authenticated_url()
    status   = _run(["git", "status", "--porcelain"], cwd=LOCAL_REPO_PATH)

    if not status:
        print("  ⚠  Žádné změny k commitování.")
        return

    print(f"  → Změněné soubory:")
    for line in status.splitlines():
        print(f"     {line}")

    _run(["git", "add", "."],                     cwd=LOCAL_REPO_PATH)
    _run(["git", "commit", "-m", commit_message], cwd=LOCAL_REPO_PATH)
    _run(["git", "push", auth_url, GIT_BRANCH],   cwd=LOCAL_REPO_PATH)

    print(f"  ✓ Push dokončen → branch: {GIT_BRANCH}")
    print(f"  ✓ Commit: {commit_message}")