import os
import subprocess
from urllib.parse import quote
from auth import get_devops_token


def _build_authenticated_url(repo_url: str) -> str:
    """
    Sestaví URL s AAD tokenem pro autentizaci do Azure DevOps.
    Token je sdílený s Fabric autentizací přes auth.py.
    """
    token = get_devops_token()

    if "://" not in repo_url:
        raise ValueError(f"Neplatné repo_url: {repo_url}")

    protocol, rest = repo_url.split("://", 1)

    # Odstraň případný existující username z URL
    if "@" in rest:
        rest = rest.split("@", 1)[1]

    return f"{protocol}://:{token}@{rest}"


def _run(cmd: list, cwd: str = None, check: bool = True) -> tuple[int, str, str]:
    """Spustí git příkaz. Vrací (returncode, stdout, stderr)."""
    result = subprocess.run(cmd, cwd=cwd, capture_output=True, text=True)
    if check and result.returncode != 0:
        raise RuntimeError(
            f"Git příkaz selhal: {' '.join(cmd)}\n"
            f"stderr: {result.stderr.strip()}"
        )
    return result.returncode, result.stdout.strip(), result.stderr.strip()


def pull_or_clone(target_config: dict) -> str:
    """
    Pokud lokální repozitář existuje → checkout base_branch + pull.
    Pokud neexistuje → git clone base_branch.

    target_config = {"repo_url": ..., "base_branch": ..., "local_path": ...}
    """
    repo_url    = target_config["repo_url"]
    base_branch = target_config["base_branch"]
    local_path  = target_config["local_path"]
    auth_url    = _build_authenticated_url(repo_url)

    if os.path.exists(os.path.join(local_path, ".git")):
        print(f"  → Repozitář nalezen: {local_path}")
        print(f"  → Checkout {base_branch} + pull...")
        _run(["git", "checkout", base_branch], cwd=local_path)
        _run(["git", "pull", auth_url, base_branch], cwd=local_path)
        print(f"  ✓ Pull dokončen.")
    else:
        print(f"  → Repozitář nenalezen, spouštím git clone...")
        print(f"  → Cíl: {local_path}")
        os.makedirs(local_path, exist_ok=True)
        _run(["git", "clone", "--branch", base_branch, auth_url, local_path])
        print(f"  ✓ Clone dokončen.")

    return local_path


def commit_and_push(target_config: dict, feature_branch: str, commit_message: str) -> None:
    """
    Vytvoří/checkout feature_branch, commitne změny a pushne.
    Po pushi vypíše URL pro vytvoření PR proti base_branch.

    Pokud nejsou žádné změny, informuje a přeskočí.
    """
    repo_url    = target_config["repo_url"]
    base_branch = target_config["base_branch"]
    local_path  = target_config["local_path"]
    auth_url    = _build_authenticated_url(repo_url)

    status = _run(["git", "status", "--porcelain"], cwd=local_path)[1]
    if not status:
        print("  ⚠  Žádné změny k commitování.")
        return

    print(f"  → Změněné soubory:")
    for line in status.splitlines():
        print(f"     {line}")

    # Checkout existing local branch or create new from current HEAD (= base_branch)
    rc, _, _ = _run(["git", "rev-parse", "--verify", feature_branch], cwd=local_path, check=False)
    if rc == 0:
        print(f"  → Feature branch existuje lokálně, checkout: {feature_branch}")
        _run(["git", "checkout", feature_branch], cwd=local_path)
    else:
        print(f"  → Vytvářím novou branch: {feature_branch}")
        _run(["git", "checkout", "-b", feature_branch], cwd=local_path)

    _run(["git", "add", "."],                       cwd=local_path)
    _run(["git", "commit", "-m", commit_message],   cwd=local_path)
    _run(["git", "push", auth_url, feature_branch], cwd=local_path)

    print(f"  ✓ Push dokončen → branch: {feature_branch}")
    print(f"  ✓ Commit: {commit_message}")

    pr_url = _build_pr_url(repo_url, feature_branch, base_branch)
    print(f"\n  📋 Otevři PR proti {base_branch}:")
    print(f"     {pr_url}")


def _build_pr_url(repo_url: str, source_branch: str, target_branch: str) -> str:
    """
    Vrátí Azure DevOps URL na PR-create stránku s předvyplněnými branchemi.
    Formát: {repo_url}/pullrequestcreate?sourceRef={source}&targetRef={target}
    """
    return (
        f"{repo_url}/pullrequestcreate"
        f"?sourceRef={quote(source_branch, safe='')}"
        f"&targetRef={quote(target_branch, safe='')}"
    )
