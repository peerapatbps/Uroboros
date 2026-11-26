@echo off
rem Step H1 - old GET /api/aquaDATService/Data under each prefix, token as Bearer / ?token= / both.
rem Win = any 200 with rows {configparam_id, trans_dtm, trans_time, trans_value}.
call "%~dp0_run.cmd" H1 03_H1_lift
pause
