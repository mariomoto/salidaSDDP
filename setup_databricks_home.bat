@echo off
setlocal
cd /d "%~dp0"

if not exist "main.py" (
    echo Place this batch file in the salidaSDDP repository folder before running it.
    exit /b 1
)

python -c "import sys; sys.exit(0 if sys.version_info >= (3, 12) else 1)"
if errorlevel 1 (
    echo Python 3.12 or newer must be installed and available as python.
    exit /b 1
)

where databricks >nul 2>nul
if not errorlevel 1 goto cli_ready
set "PATH=%LOCALAPPDATA%\Microsoft\WinGet\Packages\Databricks.DatabricksCLI_Microsoft.Winget.Source_8wekyb3d8bbwe;%PATH%"
where databricks >nul 2>nul
if errorlevel 1 (
    echo Install the Databricks CLI, then run this file again:
    echo winget install --id Databricks.DatabricksCLI --exact
    exit /b 1
)

:cli_ready
python -c "import psr.cloud, psr.factory, pandas, pyarrow; from databricks.sdk import WorkspaceClient" >nul 2>nul
if not errorlevel 1 goto dependencies_ready
echo Required Python packages are missing.
choice /c YN /m "Install PSR, pandas and Databricks packages using pip"
if errorlevel 2 exit /b 1
python -m pip install psr-cloud==6.3.0 psr-factory==5.0.0rc16 pandas -r requirements-databricks.txt
if errorlevel 1 exit /b 1
python -c "import psr.cloud, psr.factory, pandas, pyarrow; from databricks.sdk import WorkspaceClient"
if errorlevel 1 exit /b 1

:dependencies_ready
set "DATABRICKS_HOST=https://adb-511822412718373.13.azuredatabricks.net"
set "DATABRICKS_WAREHOUSE_ID=e93c9b49498c293b"
set "DATABRICKS_PSR_SECRET_SCOPE=salidasddp-psr"
set "DATABRICKS_CONFIG_PROFILE=salidasddp-home"
set "DATABRICKS_AUTH_TYPE=databricks-cli"

echo Sign in to the Databricks workspace in your browser.
call databricks auth login --host "%DATABRICKS_HOST%" --profile "%DATABRICKS_CONFIG_PROFILE%"
if errorlevel 1 exit /b 1

echo Checking access to the existing secret scope (key names only)...
call databricks secrets list-secrets "%DATABRICKS_PSR_SECRET_SCOPE%" --profile "%DATABRICKS_CONFIG_PROFILE%"
if errorlevel 1 (
    echo Cannot access the Databricks secret scope.
    exit /b 1
)

if not exist "C:\PSR\passkey.txt" (
    echo.
    echo The desktop app also requires C:\PSR\passkey.txt on this PC.
    echo Transfer the authorized passkey securely before running the app.
)

echo.
echo Setup is active in the new command window only.
echo Run python main.py there when ready.
echo Existing Databricks secrets were not copied or displayed.
cmd /k "cd /d ""%~dp0"""
endlocal
