@echo off
rem Internal runner. Usage: _run.cmd <STEPS|LOGIN> <label>
setlocal
set "KIT=%~dp0"
call "%KIT%_config.cmd"
set "EXE=%KIT%bin\Uroboros.exe"
set "RES=%KIT%results"

if not exist "%EXE%" ( echo [x] missing %EXE% & exit /b 9 )
if not exist "%KIT%bin\media\aquadat2.ini" if not defined AQ2_USER ( echo [x] no credentials - run 00_check_env.cmd first & exit /b 9 )
if exist "%RES%\LOGIN_FAILED.flag" (
  echo [x] A previous login FAILED. Fix bin\media\aquadat2.ini, then delete results\LOGIN_FAILED.flag
  echo     ^(AD lockout guard: refusing to try again automatically^)
  exit /b 8
)
if not exist "%RES%" mkdir "%RES%"

set "AQ2_GUESS_OUT=%RES%"
set "AQ2_GUESS_STEPS=%~1"
set "AQ2_GUESS_DELAY_MS=%DELAY_MS%"
for /f %%t in ('powershell -NoProfile -Command "(Get-Date).ToString('yyyyMMdd_HHmmss',[cultureinfo]::InvariantCulture)"') do set "TS=%%t"
set "LOG=%RES%\%TS%_%~2.log"

chcp 65001 >nul
echo === %~2  plant=%PLANT% stationtype=%STTYPE% day=%DAY% ===
echo running... (log: %LOG%)
if /i "%~1"=="LOGIN" (
  "%EXE%" --probe-aq2 > "%LOG%" 2>&1
) else (
  "%EXE%" --probe-aq2-guess %PLANT% %STTYPE% %DAY% > "%LOG%" 2>&1
)
set "RC=%ERRORLEVEL%"
type "%LOG%"
echo.
echo exit code = %RC%

rem login failure: --probe-aq2 any non-zero; --probe-aq2-guess returns 2 on login fail
set "LF="
if /i "%~1"=="LOGIN" if not "%RC%"=="0" set "LF=1"
if /i not "%~1"=="LOGIN" if "%RC%"=="2" set "LF=1"
if defined LF (
  > "%RES%\LOGIN_FAILED.flag" echo %TS% %~2 rc=%RC%
  echo [x] LOGIN FAILED - later steps are blocked until you delete results\LOGIN_FAILED.flag
)
endlocal & exit /b %RC%
