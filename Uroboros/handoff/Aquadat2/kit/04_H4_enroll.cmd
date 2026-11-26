@echo off
rem Step H4 - is /api/aquaDATService/Enroll still routed? GET only, NO credentials sent. 405 = exists.
call "%~dp0_run.cmd" H4 04_H4_enroll
pause
