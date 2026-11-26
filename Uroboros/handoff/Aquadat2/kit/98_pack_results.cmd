@echo off
rem Zip results\ to bring back off-site. Contains raw responses + SPA bundle; tokens in URLs are masked.
setlocal
set "KIT=%~dp0"
for /f %%t in ('powershell -NoProfile -Command "(Get-Date).ToString('yyyyMMdd_HHmmss',[cultureinfo]::InvariantCulture)"') do set "TS=%%t"
powershell -NoProfile -Command "Compress-Archive -Path '%KIT%results\*' -DestinationPath '%KIT%aq2_guess_results_%TS%.zip' -Force"
echo -^> %KIT%aq2_guess_results_%TS%.zip
pause
