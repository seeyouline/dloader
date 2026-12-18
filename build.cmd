@echo off
REM Wrapper because the local PowerShell execution policy blocks running .ps1 directly.
REM Usage: build.cmd test  |  build.cmd build  |  build.cmd check
REM NOTE: keep this file ASCII-only; cmd.exe reads it with the OEM codepage.
setlocal
set "PS=powershell"
where pwsh >nul 2>nul && set "PS=pwsh"
"%PS%" -NoProfile -ExecutionPolicy Bypass -File "%~dp0build.ps1" %*
exit /b %ERRORLEVEL%
