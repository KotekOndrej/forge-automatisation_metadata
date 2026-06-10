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

if /I "%~1"=="update"    ( powershell -NoProfile -ExecutionPolicy Bypass -File "%ROOT%\scripts\update.ps1"    & exit /b %errorlevel% )
if /I "%~1"=="init"      ( powershell -NoProfile -ExecutionPolicy Bypass -File "%ROOT%\scripts\init-user.ps1" & exit /b %errorlevel% )
if /I "%~1"=="--version" ( git -C "%ROOT%" rev-parse --short HEAD & exit /b %errorlevel% )

if not exist "%ROOT%\.venv\Scripts\python.exe" (
    echo [forge] venv nenalezen: "%ROOT%\.venv"
    echo [forge] Spust nejdriv bootstrap: "%ROOT%\scripts\install.ps1"
    exit /b 1
)

"%ROOT%\.venv\Scripts\python.exe" "%ROOT%\main.py" %*
exit /b %errorlevel%
