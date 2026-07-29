# ============================================================
#  update.ps1  (volano pres 'forge update')
# ============================================================
#  Stahne nejnovejsi verzi AKTUALNE checknute vetve a doinstaluje
#  pripadne nove zavislosti. NEvyzaduje admina ani 'az login'.
#
#  - Reset na upstream aktualni vetve ('@{u}'), NE hardcoded main.
#    -> Standardni install je na main a tahne origin/main.
#    -> Install docasne prepnuty na feature vetev tahne tu svou;
#       zpet staci JEDNOU: git checkout main (bez upravy skriptu).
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
# gc.auto=0: fetch jinak muze spustit auto-gc (repack), ktery na Windows
# nedokaze smazat stary pack drzeny jinym procesem (Defender, jiny git)
# a zablokuje se na interaktivnim 'Unlink of file ... failed. (y/n)'.
# Uklid resi vlastni krok [4/4] nize, kde dotaz nemuze nastat.
Write-Host "[1/4] git fetch origin ..."
& git -C $Root -c gc.auto=0 fetch origin
if ($LASTEXITCODE -ne 0) { throw "git fetch selhal (exit $LASTEXITCODE). Over git credentials k 'framework' originu." }

Write-Host "[2/4] git reset --hard $upstream ..."
& git -C $Root reset --hard "@{u}"
if ($LASTEXITCODE -ne 0) { throw "git reset --hard selhal (exit $LASTEXITCODE)." }

# --- zavislosti -------------------------------------------------
Write-Host "[3/4] pip install -r requirements.txt ..."
if (-not (Test-Path $VenvPy)) {
    throw "venv nenalezen ($VenvPy). Spust nejdriv scripts\install.ps1."
}
& $VenvPy -m pip install -r $Reqs
if ($LASTEXITCODE -ne 0) { throw "pip install selhal (exit $LASTEXITCODE)." }

# --- uklid git objektu (best-effort, nikdy nefatalni) -----------
#  - gc jde pres cmd s stdin z NUL: git pri neinteraktivnim stdin
#    na 'Unlink ... (y/n)' automaticky odpovi 'n' misto cekani.
#  - orphan pack-*.idx/.rev/.bitmap bez odpovidajiciho .pack jsou
#    pozustatky po neuspesnem unlinku ('git count-objects -v' je hlasi
#    jako garbage a fetch na ne warninguje) -> smazat, co jde.
Write-Host "[4/4] uklid git objektu ..."
$prevEap = $ErrorActionPreference
$ErrorActionPreference = "Continue"
try {
    cmd /c "git -C ""$Root"" gc --auto --quiet <NUL" 2>&1 | Out-Null

    $packDir = Join-Path $Root ".git\objects\pack"
    Get-ChildItem -Path $packDir -Filter "pack-*" -File -ErrorAction SilentlyContinue |
        Where-Object { $_.Extension -in ".idx", ".rev", ".bitmap" } |
        Where-Object { -not (Test-Path ([IO.Path]::ChangeExtension($_.FullName, ".pack"))) } |
        ForEach-Object {
            Remove-Item $_.FullName -Force -ErrorAction SilentlyContinue
            if (-not (Test-Path $_.FullName)) { Write-Host "      smazan orphan $($_.Name)" }
        }
} catch {
    Write-Host "      uklid preskocen: $($_.Exception.Message)" -ForegroundColor DarkYellow
}
$ErrorActionPreference = $prevEap
$global:LASTEXITCODE = 0

$sha = (& git -C $Root rev-parse --short HEAD).Trim()
Write-Host ""
Write-Host "Hotovo. Aktualizovano na $branch @ $sha" -ForegroundColor Green
