@echo off
:: ==========================================
:: USER CONFIGURATION
:: ==========================================
set "SOURCE=\\10.100.2.12\Review\AdInfo"
set "DESTINATION=D:\Responce\TXT IN"

echo ======================================================
echo  Robocopy Active Monitor Mode Started
echo  Checking %SOURCE% every 2 minutes...
echo  * Copying new .txt files from source.
echo  * Automatically DELETING files older than 30 days from DESTINATION.
echo  * SOURCE server will NOT be changed.
echo  Press CTRL+C in this window to stop monitoring.
echo ======================================================
echo.

:LOOP
:: 1. Copy new/changed files from the last 30 days
robocopy "%SOURCE%" "%DESTINATION%" *.txt /S /Z /XO /MAXAGE:30 /R:3 /W:5

:: 2. Delete any .txt files in the destination folder older than 15 days
forfiles /p "%DESTINATION%" /s /m *.txt /d -30 /c "cmd /c del /q @path" 2>nul

:: 3. Wait for 2 minutes (120 seconds) before checking again
timeout /t 120 /nobreak

goto :LOOP