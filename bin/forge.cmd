@echo off
REM ============================================================
REM  forge - launcher pro centralni instalaci frameworku
REM ============================================================
REM  Self-locating pres %~dp0 -> funguje z libovolneho cwd.
REM  Python pri spusteni "python ...\main.py" prida adresar
REM  main.py na sys.path[0], takze package importy (config,
REM  fabric, ...) i Jinja2 sablony resolvuji bez PYTHONPATH.
REM
REM  Subcommandy:
REM    forge update      -> stahne nejnovejsi verzi (scripts\update.ps1)
REM    forge init        -> zalozi per-user config (scripts\init-user.ps1)
REM    forge --version   -> vypise nainstalovany git SHA
REM    forge <args...>   -> pass-through na main.py
REM ============================================================
setlocal
set "ROOT=%~dp0.."

REM Subcommandy pres goto: 'exit /b %errorlevel%' primo v ( ) bloku by se
REM expandoval v parse-time (vzdy 0) a exit /b bez argumentu se pres cmd /c
REM nepropaguje. Na samostatnem radku za prikazem je hodnota spravna.
if /I "%~1"=="update"    goto :update
if /I "%~1"=="init"      goto :init
if /I "%~1"=="--version" goto :version

if not exist "%ROOT%\.venv\Scripts\python.exe" (
    echo [forge] venv nenalezen: "%ROOT%\.venv"
    echo [forge] Spust nejdriv bootstrap: "%ROOT%\scripts\install.ps1"
    exit /b 1
)

"%ROOT%\.venv\Scripts\python.exe" "%ROOT%\main.py" %*
exit /b %errorlevel%

:update
powershell -NoProfile -ExecutionPolicy Bypass -File "%ROOT%\scripts\update.ps1"
exit /b %errorlevel%

:init
powershell -NoProfile -ExecutionPolicy Bypass -File "%ROOT%\scripts\init-user.ps1"
exit /b %errorlevel%

:version
git -C "%ROOT%" rev-parse --short HEAD
exit /b %errorlevel%
