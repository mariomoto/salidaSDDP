@echo off
setlocal

set "CLI_PATH="
for /f "delims=" %%I in ('where databricks 2^>nul') do (
    if not defined CLI_PATH set "CLI_PATH=%%I"
)
if not defined CLI_PATH (
    set "WINGET_CLI=%LOCALAPPDATA%\Microsoft\WinGet\Packages\Databricks.DatabricksCLI_Microsoft.Winget.Source_8wekyb3d8bbwe\databricks.exe"
    if exist "%WINGET_CLI%" set "CLI_PATH=%WINGET_CLI%"
)

setx DATABRICKS_HOST "https://adb-511822412718373.13.azuredatabricks.net" >nul
setx DATABRICKS_WAREHOUSE_ID "e93c9b49498c293b" >nul
setx DATABRICKS_PSR_SECRET_SCOPE "salidasddp-psr" >nul
setx DATABRICKS_CONFIG_PROFILE "salidasddp-home" >nul
setx DATABRICKS_AUTH_TYPE "databricks-cli" >nul

if defined CLI_PATH (
    setx DATABRICKS_CLI_PATH "%CLI_PATH%" >nul
    echo DATABRICKS_CLI_PATH set to %CLI_PATH%
) else (
    echo WARNING: databricks.exe was not found. Install Databricks CLI and re-run this script:
    echo   winget install --id Databricks.DatabricksCLI --exact
)

echo.
echo Databricks user environment variables saved.
echo Open a new terminal or restart VS Code for changes to take effect.
endlocal
