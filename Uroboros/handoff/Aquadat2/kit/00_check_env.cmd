@echo off
rem Step 0 - offline/env checks. Does NOT log in.
setlocal
set "KIT=%~dp0"
call "%KIT%_config.cmd"
echo === 00 check env ===
if exist "%KIT%bin\Uroboros.exe" ( echo [ok] bin\Uroboros.exe ) else ( echo [x] bin\Uroboros.exe missing )

where dotnet >nul 2>&1 || ( echo [x] dotnet not found - install .NET 10 Runtime ^(x64^) & goto :ini )
dotnet --list-runtimes | findstr /c:"Microsoft.NETCore.App 10." >nul && ( echo [ok] .NET 10 runtime ) || echo [x] .NET 10 runtime missing - install .NET 10 Runtime ^(x64^)

:ini
set "INI=%KIT%bin\media\aquadat2.ini"
set "REPO_INI=%KIT%..\..\..\bin\Debug\net10.0\media\aquadat2.ini"
if exist "%INI%" goto :ini_ok
if not exist "%KIT%bin\media" mkdir "%KIT%bin\media"
if exist "%REPO_INI%" (
  copy /y "%REPO_INI%" "%INI%" >nul && echo [ok] copied aquadat2.ini from the repo build output
  goto :ini_ok
)
copy /y "%KIT%aquadat2.ini.template" "%INI%" >nul
echo [!] created bin\media\aquadat2.ini from the template - fill USERNAME/PASSWORD, save, then rerun this
start "" notepad "%INI%"
goto :net
:ini_ok
echo [ok] bin\media\aquadat2.ini present
findstr /b /i /c:"USERNAME=water.mwa" "%INI%" >nul || echo [!] USERNAME should look like water.mwa\^<samaccount^>

:net
set "B=https://aquadat2.mwa.co.th"
if defined AQ2_BASE set "B=%AQ2_BASE%"
for /f %%c in ('curl -s -o nul -m 10 -w "%%{http_code}" "%B%/"') do set "C1=%%c"
for /f %%c in ('curl -s -o nul -m 10 -w "%%{http_code}" "%B%/env-config.js"') do set "C2=%%c"
echo [net] %B%/              -^> %C1%
echo [net] %B%/env-config.js -^> %C2%
if "%C1%"=="200" ( echo [ok] aquadat2 reachable ) else ( echo [x] aquadat2 NOT reachable - are you on the MWA network? )

if exist "%KIT%results\LOGIN_FAILED.flag" echo [!] results\LOGIN_FAILED.flag exists - steps are blocked until you delete it
echo.
echo params: plant=%PLANT% stationtype=%STTYPE% day=%DAY%  (edit _config.cmd)
pause
