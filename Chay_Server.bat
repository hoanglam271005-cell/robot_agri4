@echo off
chcp 65001 >nul
title RobotAgri4 Dashboard Server
cd /d "%~dp0"
echo Dang khoi dong server...
python run_server.py
if %errorlevel% neq 0 (
    echo.
    echo [LOI] Khong tim thay Python. Hay cai Python tai https://www.python.org/downloads/
    echo Nho tick vao o "Add Python to PATH" khi cai dat.
    pause
)
