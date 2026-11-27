@echo off
rem agy-monitor launcher: starts the local server (if needed) and opens a standalone app window.
rem Usage: start-monitor.bat [--port 18790] [--no-window] [--width 560] [--height 900] [--stop]
node "%~dp0scripts\launch.mjs" %*
