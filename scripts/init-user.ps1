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

Write-Host ""
Write-Host "Dalsi kroky:"
Write-Host "  1) Uprav cesty v:  $UserCfg"
Write-Host "     napr.  LOCAL_REPO_PATHS = { 'bronze': r'D:\DBT\TVE_JMENO\fabric-dbt-bronze' }"
Write-Host "  2) Prihlas se do Azure (jednou, ~90 dni):"
Write-Host "       az login"
Write-Host ""
Write-Host "Pozn.: metadata-only behy (--generators metadata) tento config nepotrebuji."
