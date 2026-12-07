@echo off
rem AquaDAT2 CTS read probe - run on the INTERNAL network. Read-only, logs in once.
rem Extra args are passed through, e.g.:  10_cts_probe.cmd -Plant 1 -Types rws,tps -Day 2026-12-06
powershell -NoProfile -ExecutionPolicy Bypass -File "%~dp010_cts_probe.ps1" %*
echo.
pause
