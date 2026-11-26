@echo off
rem Step H3 - try 4 body shapes (snake / camel / write-mirror / spa-grid) on live routes.
rem Uses results\alive_routes.txt from step H2. Extra route(s) can be passed as arguments:
rem   06_H3_bodies.cmd /apibackend/api/Trans/PTransJsonList
if not "%~1"=="" set "AQ2_GUESS_ROUTE=%*"
call "%~dp0_run.cmd" H3 06_H3_bodies
pause
