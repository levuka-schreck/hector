@echo off
rem Build hector on Windows: sets up Go if needed, then vets, tests and
rem builds bin\hector.exe. Double-click it, or run it from cmd.exe.
rem Options pass through to build.ps1, for example:
rem   build.cmd -Cross       also build every supported platform
rem   build.cmd -NoTest      skip go vet and the unit tests
rem   build.cmd -GoVersion 1.25.1
powershell -NoProfile -ExecutionPolicy Bypass -File "%~dp0build.ps1" %*
set "ACHILLES_RC=%ERRORLEVEL%"
rem Keep the window open when started from Explorer.
echo %CMDCMDLINE% | findstr /i /c:"%~nx0" >nul && pause
exit /b %ACHILLES_RC%
