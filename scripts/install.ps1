# ============================================================
#  install.ps1 - bootstrap centralni instalace frameworku
# ============================================================
#  Spousti se JEDNOU po naklonovani repa do install adresare
#  (napr. D:\Programs\fabric_framework). NEvyzaduje admina -
#  jen vytvori .venv a doinstaluje zavislosti.
#
#  Machine PATH (aby slo volat 'forge' odkudkoli) pridava
#  samostatny scripts\add-to-path.ps1 jako administrator.
#
#  Pouziti:
#      D:\Programs\fabric_framework\scripts\install.ps1
# ============================================================

$ErrorActionPreference = "Stop"

$Root   = Split-Path $PSScriptRoot -Parent
$VenvDir = Join-Path $Root ".venv"
$VenvPy  = Join-Path $VenvDir "Scripts\python.exe"
$Reqs    = Join-Path $Root "requirements.txt"

Write-Host "============================================================"
Write-Host " forge bootstrap" -ForegroundColor Cyan
Write-Host " Install root: $Root"
Write-Host "============================================================"

# --- 1) Python >= 3.10 na PATH -----------------------------------
$py = Get-Command python -ErrorAction SilentlyContinue
if (-not $py) {
    throw "Python nenalezen na PATH. Nainstaluj Python 3.10+ a zkus znovu."
}
$verOk = & python -c "import sys; print(1 if sys.version_info >= (3,10) else 0)"
if ($verOk.Trim() -ne "1") {
    $ver = & python -c "import sys; print('.'.join(map(str, sys.version_info[:3])))"
    throw "Python $ver je prilis stary. Vyzadovano 3.10+."
}
Write-Host "[1/3] Python OK ($($py.Source))" -ForegroundColor Green

# --- 2) venv -----------------------------------------------------
if (Test-Path $VenvPy) {
    Write-Host "[2/3] venv uz existuje, preskakuji vytvoreni." -ForegroundColor Yellow
} else {
    Write-Host "[2/3] Vytvarim venv v $VenvDir ..."
    & python -m venv $VenvDir
    if ($LASTEXITCODE -ne 0) { throw "Vytvoreni venv selhalo (exit $LASTEXITCODE)." }
}

# --- 3) zavislosti ----------------------------------------------
Write-Host "[3/3] Instaluji zavislosti z requirements.txt ..."
& $VenvPy -m pip install --upgrade pip
if ($LASTEXITCODE -ne 0) { throw "pip upgrade selhal (exit $LASTEXITCODE)." }
& $VenvPy -m pip install -r $Reqs
if ($LASTEXITCODE -ne 0) { throw "pip install -r requirements.txt selhal (exit $LASTEXITCODE)." }

Write-Host ""
Write-Host "============================================================"
Write-Host " Hotovo. Bootstrap dokoncen." -ForegroundColor Green
Write-Host "============================================================"
Write-Host ""
Write-Host "Dalsi kroky:"
Write-Host ""
Write-Host "  1) Machine PATH (aby slo volat 'forge' odkudkoli) - pusti ADMIN:"
Write-Host "       $Root\scripts\add-to-path.ps1"
Write-Host "     Do te doby lze forge volat plnou cestou:"
Write-Host "       $Root\bin\forge.cmd --version"
Write-Host ""
Write-Host "  2) Per-user config (kazdy uzivatel jednou):"
Write-Host "       forge init        # zalozi %USERPROFILE%\.forge\local.py"
Write-Host "       # -> uprav cestu k dbt-bronze checkoutu"
Write-Host "       az login          # ~90 dni"
Write-Host ""
Write-Host "  3) Bezne pouziti:"
Write-Host "       forge --source-id 3 --database L01_Stage --schema sap --objects Material --generators all"
Write-Host ""
