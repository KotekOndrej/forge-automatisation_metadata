# ============================================================
#  init-user.ps1  (volano pres 'forge init')
# ============================================================
#  Zalozi per-user konfiguraci pro aktualne prihlaseneho uzivatele:
#      %USERPROFILE%\.forge\local.py
#  (zkopiruje sablonu z config\local.py.example, pokud jeste neni).
#
#  Tento soubor drzi JEN osobni cesty daneho uzivatele
#  (LOCAL_REPO_PATHS = kam ma naklonovany dbt-bronze repo).
#  Je mimo install adresar, takze ho 'forge update' nikdy neprepise.
#
#  Pouziti:
#      forge init
# ============================================================

$ErrorActionPreference = "Stop"

$Root     = Split-Path $PSScriptRoot -Parent
$Example  = Join-Path $Root "config\local.py.example"
$UserDir  = Join-Path $env:USERPROFILE ".forge"
$UserCfg  = Join-Path $UserDir "local.py"

if (-not (Test-Path $Example)) {
    throw "Sablona nenalezena: $Example"
}

if (-not (Test-Path $UserDir)) {
    New-Item -ItemType Directory -Path $UserDir | Out-Null
}

if (Test-Path $UserCfg) {
    Write-Host "[forge init] Config uz existuje: $UserCfg" -ForegroundColor Yellow
    Write-Host "[forge init] Nic neprepisuji. Pokud chces zacit znovu, smaz ho a spust 'forge init' znovu."
} else {
    Copy-Item $Example $UserCfg
    Write-Host "[forge init] Vytvoreno: $UserCfg" -ForegroundColor Green
}

# --- git safe.directory (per-user, global) pro sdileny install ----
# Sdileny klon v install adresari vlastni uzivatel, ktery instaloval.
# Bez tohoto by git u OSTATNICH uzivatelu hlasil "dubious ownership"
# a forge --version / forge update by spadlo. Global scope = cte ho
# dany uzivatel vzdy, bez admina (spolehlivejsi nez system config).
$rootFwd = $Root.Replace('\', '/')
try {
    $existing = & git config --global --get-all safe.directory
    if ($LASTEXITCODE -ne 0) { $existing = @() }
    $hasSafe = $false
    foreach ($e in $existing) {
        if ($e -eq $rootFwd -or $e -eq '*') { $hasSafe = $true; break }
    }
    if ($hasSafe) {
        Write-Host "[forge init] git safe.directory uz nastaveno pro $rootFwd." -ForegroundColor Yellow
    } else {
        & git config --global --add safe.directory $rootFwd
        Write-Host "[forge init] git safe.directory (global) pridano: $rootFwd" -ForegroundColor Green
    }
} catch {
    Write-Host "[forge init] Pozor: git nenalezen, safe.directory nenastaveno." -ForegroundColor Yellow
    Write-Host "             Po instalaci gitu spust: git config --global --add safe.directory $rootFwd"
}

Write-Host ""
Write-Host "Dalsi kroky:"
Write-Host "  1) Uprav cesty v:  $UserCfg"
Write-Host "     napr.  LOCAL_REPO_PATHS = { 'bronze': r'D:\DBT\TVE_JMENO\fabric-dbt-bronze' }"
Write-Host "  2) Prihlas se do Azure (jednou, ~90 dni):"
Write-Host "       az login"
Write-Host ""
Write-Host "Pozn.: metadata-only behy (--generators metadata) tento config nepotrebuji."
