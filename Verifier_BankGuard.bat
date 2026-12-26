@echo off
setlocal
chcp 65001 >nul
pushd "%~dp0" || exit /b 1
python -X utf8 "scripts\qualification.py" %*
set "result=%errorlevel%"
popd
if not defined BANKGUARD_AUTO pause
exit /b %result%
