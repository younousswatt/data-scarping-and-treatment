@echo off
REM Lanceur Windows : double-clic. Installe tout au premier lancement, puis demarre le pipeline.
REM Usage en ligne de commande : lancer.bat https://exemple.com -y --max-pages 300
chcp 65001 >nul
cd /d "%~dp0"
set "PYTHONUTF8=1"

where py >nul 2>nul && (set "PY=py -3") || (set "PY=python")
%PY% --version >nul 2>nul
if errorlevel 1 (
    echo Python est introuvable. Installez Python 3.10+ depuis python.org
    echo en cochant "Add python.exe to PATH", puis relancez.
    goto :fin
)

if not exist ".venv\installe.ok" (
    echo Premiere utilisation : installation des dependances, une seule fois...
    %PY% -m venv .venv
    if errorlevel 1 goto :erreur
    ".venv\Scripts\python.exe" -m pip install --quiet --upgrade pip
    ".venv\Scripts\python.exe" -m pip install --quiet -r collecteur\requirements.txt
    if errorlevel 1 goto :erreur
    type nul > ".venv\installe.ok"
)

".venv\Scripts\python.exe" pipeline.py %*
goto :fin

:erreur
echo L'installation a echoue. Verifiez votre connexion Internet puis relancez.

:fin
pause
