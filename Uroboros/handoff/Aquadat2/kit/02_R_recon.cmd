@echo off
rem Step R - download SPA bundle, list every /api/<Ctrl>/<Action>, try swagger.
rem Look at: results\routes_from_bundle.txt  (Trans/* names are printed on screen)
call "%~dp0_run.cmd" R 02_R_recon
pause
