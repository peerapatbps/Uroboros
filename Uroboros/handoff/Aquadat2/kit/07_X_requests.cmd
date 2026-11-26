@echo off
rem Step X - fire explicit read requests from a file, one per line: <route> <json>
rem   07_X_requests.cmd [file]     (default: requests.txt next to this script)
rem Lines starting with # are comments. Mutating-looking action names are still blocked.
setlocal
set "F=%~1"
if "%F%"=="" set "F=%~dp0requests.txt"
set "AQ2_GUESS_REQS=%F%"
call "%~dp0_run.cmd" X 07_X_requests
pause
