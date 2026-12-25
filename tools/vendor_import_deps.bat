@echo off
uv pip install --python-version 3.14 --python-platform x86_64-pc-windows-msvc --target "%~dp0..\ftpclient\vendor-import" --no-deps --only-binary=:all: pycryptodome==4.2.0
if errorlevel 1 exit /b %ERRORLEVEL%
uv pip install --python-version 3.14 --python-platform x86_64-pc-windows-msvc --target "%~dp0..\ftpclient\vendor-import" --no-deps "python-ftp-account-readers @ git+https://github.com/BenjaminKobjolke/python-ftp-account-readers.git@87eb7d7e0513211e518fe7de00ac5b80a652f914"
if errorlevel 1 exit /b %ERRORLEVEL%
exit /b 0
