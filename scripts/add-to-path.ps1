# ============================================================
#  add-to-path.ps1 - prida forge na Machine PATH
# ============================================================
#  Vyzaduje ADMINISTRATORA. Spousti se JEDNOU - pak je prikaz
#  'forge' dostupny vsem uzivatelum stanice (po otevreni noveho
#  shellu / re-loginu).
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

Write-Host ""
Write-Host "Over: otevri novy PowerShell a spust:  forge --version"
