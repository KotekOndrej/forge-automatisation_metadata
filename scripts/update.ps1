# ============================================================
#  update.ps1  (volano pres 'forge update')
# ============================================================
#  Stahne nejnovejsi verzi AKTUALNE checknute vetve a doinstaluje
#  pripadne nove zavislosti. NEvyzaduje admina ani 'az login'.
#
#  - Reset na upstream aktualni vetve ('@{u}'), NE hardcoded main.
#    -> Testovaci install bezi na feature/project-wrapper a tahne ji.
#    -> Az po merge do main staci JEDNOU: git checkout main
#       a od te chvile update tahne origin/main (bez upravy skriptu).
#  - Gitignored .venv a config\local.py zustavaji zachovane.
#
#  Pouziti:
#      forge update
# ============================================================

$ErrorActionPreference = "Stop"

$Root   = Split-Path $PSScriptRoot -Parent
$VenvPy = Join-Path $Root ".venv\Scripts\python.exe"
$Reqs   = Join-Path $Root "requirements.txt"

if (-not (Test-Path (Join-Path $Root ".git"))) {
    throw "Install adresar neni git repo: $Root"
}

# --- aktualni vetev + kontrola upstreamu ------------------------
$branch = (& git -C $Root rev-parse --abbrev-ref HEAD).Trim()
$upstream = & git -C $Root rev-parse --abbrev-ref --symbolic-full-name "@{u}"
if ($LASTEXITCODE -ne 0) {
    throw @"
Vetev '$branch' nema nastaveny upstream, nevim odkud aktualizovat.
Nastav ho jednou:
    git -C "$Root" branch --set-upstream-to=origin/$branch $branch
"@
}
$upstream = $upstream.Trim()

Write-Host "============================================================"
Write-Host " forge update" -ForegroundColor Cyan
Write-Host " Vetev: $branch  (upstream: $upstream)"
Write-Host "============================================================"

# --- fetch + hard reset na upstream -----------------------------
Write-Host "[1/3] git fetch origin ..."
& git -C $Root fetch origin
if ($LASTEXITCODE -ne 0) { throw "git fetch selhal (exit $LASTEXITCODE). Over git credentials k 'framework' originu." }

Write-Host "[2/3] git reset --hard $upstream ..."
& git -C $Root reset --hard "@{u}"
if ($LASTEXITCODE -ne 0) { throw "git reset --hard selhal (exit $LASTEXITCODE)." }

# --- zavislosti -------------------------------------------------
Write-Host "[3/3] pip install -r requirements.txt ..."
if (-not (Test-Path $VenvPy)) {
    throw "venv nenalezen ($VenvPy). Spust nejdriv scripts\install.ps1."
}
& $VenvPy -m pip install -r $Reqs
if ($LASTEXITCODE -ne 0) { throw "pip install selhal (exit $LASTEXITCODE)." }

$sha = (& git -C $Root rev-parse --short HEAD).Trim()
Write-Host ""
Write-Host "Hotovo. Aktualizovano na $branch @ $sha" -ForegroundColor Green
