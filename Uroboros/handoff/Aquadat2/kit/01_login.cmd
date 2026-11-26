@echo off
rem Step 1 - ADFS SAML login only (one attempt). Run this before anything else.
call "%~dp0_run.cmd" LOGIN 01_login
pause
