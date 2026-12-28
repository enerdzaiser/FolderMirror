@echo off
chcp 65001 >nul
cd /d "%~dp0"
echo Сборка FolderMirror.exe (GUI + трей)...
python -m pip install pyinstaller >nul 2>&1
python -m PyInstaller --noconfirm --clean --onefile --windowed --name FolderMirror ^
  --collect-submodules watchdog --collect-submodules pystray --hidden-import pystray._win32 ^
  --distpath dist --workpath build main_gui.py
if errorlevel 1 (
  echo Ошибка сборки GUI.
  pause
  exit /b 1
)
copy /Y "dist\FolderMirror.exe" "FolderMirror.exe" >nul

echo Сборка FolderMirrorCLI.exe (консольные команды)...
python -m PyInstaller --noconfirm --clean --onefile --console --name FolderMirrorCLI ^
  --collect-submodules watchdog --distpath dist --workpath build main.py
if errorlevel 1 (
  echo Ошибка сборки CLI.
  pause
  exit /b 1
)
copy /Y "dist\FolderMirrorCLI.exe" "FolderMirrorCLI.exe" >nul
echo Готово: %~dp0FolderMirror.exe и FolderMirrorCLI.exe
pause
