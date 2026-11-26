@echo off
rem Step H2 - POST {} to guessed read siblings of PTransJsonUpdate (+ Trans/Data routes found by step R).
rem Non-404 = route exists. Live routes are saved to results\alive_routes.txt for step H3.
call "%~dp0_run.cmd" H2 05_H2_rest
pause
