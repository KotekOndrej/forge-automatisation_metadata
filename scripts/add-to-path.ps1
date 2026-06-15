# ============================================================
#  add-to-path.ps1 - admin setup centralni instalace (JEDNOU)
# ============================================================
#  Vyzaduje ADMINISTRATORA. Provede dve veci pro vsechny uzivatele:
#    1) prida bin\ na Machine PATH -> prikaz 'forge' odkudkoli
#    2) nastavi git safe.directory (system) na install adresar
#       -> jinak git u jineho uzivatele nez vlastnika klonu hlasi
#          "dubious ownership" a 'forge --version'/'forge update' spadne.
#
#  Pouziti (PowerShell jako administrator):
#      D:\Programs\fabric_framework\scripts\add-to-path.ps1
# ============================================================

$ErrorActionPreference = "Stop"

$Root   = Split-Path $PSScriptRoot -Parent
$BinDir = Join-Path $Root "bin"

# --- kontrola elevace -------------------------------------------
$isAdmin = ([Security.Principal.WindowsPrincipal][Security.Principal.WindowsIdentity]::GetCurrent()).IsInRole(
    [Security.Principal.WindowsBuiltinRole]::Administrator)
if (-not $isAdmin) {
    throw "Tento skript vyzaduje administratora. Otevri PowerShell pres 'Run as administrator' a spust znovu."
}

if (-not (Test-Path $BinDir)) {
    throw "Adresar bin nenalezen: $BinDir (spustil jsi nejdriv install.ps1?)"
}

# --- idempotentni pridani do Machine PATH -----------------------
$machinePath = [Environment]::GetEnvironmentVariable('Path', 'Machine')
if (-not $machinePath) { $machinePath = "" }

$normalized = $BinDir.TrimEnd('\')
$already = $false
foreach ($entry in ($machinePath -split ';')) {
    if ($entry.Trim().TrimEnd('\') -ieq $normalized) { $already = $true; break }
}

if ($already) {
    Write-Host "[add-to-path] '$BinDir' uz je na Machine PATH - nic nemenim." -ForegroundColor Yellow
} else {
    $newPath = ($machinePath.TrimEnd(';') + ';' + $BinDir).TrimStart(';')
    [Environment]::SetEnvironmentVariable('Path', $newPath, 'Machine')
    Write-Host "[add-to-path] Pridano na Machine PATH: $BinDir" -ForegroundColor Green
    Write-Host "[add-to-path] Otevri NOVY shell, aby se zmena projevila." -ForegroundColor Cyan
}

# --- git safe.directory (system) pro sdileny klon ---------------
# Repo vlastni uzivatel, ktery klonoval (install.ps1). Bez tohoto by
# git u ostatnich uzivatelu hlasil "dubious ownership" a forge --version
# / forge update by spadlo. System scope = plati pro vsechny uzivatele.
$rootFwd = $Root.Replace('\', '/')
$existing = & git config --system --get-all safe.directory
if ($LASTEXITCODE -ne 0) { $existing = @() }
$hasSafe = $false
foreach ($e in $existing) {
    if ($e -eq $rootFwd -or $e -eq '*') { $hasSafe = $true; break }
}
if ($hasSafe) {
    Write-Host "[add-to-path] git safe.directory uz nastaveno pro $rootFwd." -ForegroundColor Yellow
} else {
    & git config --system --add safe.directory $rootFwd
    if ($LASTEXITCODE -ne 0) { throw "git config --system safe.directory selhal (exit $LASTEXITCODE)." }
    Write-Host "[add-to-path] git safe.directory (system) pridano: $rootFwd" -ForegroundColor Green
}

Write-Host ""
Write-Host "Over: otevri novy PowerShell a spust:  forge --version"
