@echo off
setlocal
cd /d "%~dp0" || exit /b 1
where docker >nul 2>nul || (
  echo Docker Desktop with Linux containers and Docker Compose is required. 1>&2
  exit /b 1
)
docker compose version >nul || exit /b 1
docker info >nul || exit /b 1
if exist ".env" goto launch

rem Use the built-in Windows PowerShell to generate credentials. Keep existing settings.
powershell.exe -NoProfile -NonInteractive -Command ^
  "$ErrorActionPreference = 'Stop';" ^
  "$rng = [Security.Cryptography.RandomNumberGenerator]::Create();" ^
  "function New-Hex { $bytes = New-Object byte[] 24; $rng.GetBytes($bytes); [BitConverter]::ToString($bytes).Replace('-','').ToLowerInvariant() }" ^
  "$text = [IO.File]::ReadAllText('.env.example');" ^
  "$text = $text.Replace('POSTGRES_PASSWORD=', ('POSTGRES_PASSWORD=' + (New-Hex)));" ^
  "$text = $text.Replace('GOTIFY_PASSWORD=', ('GOTIFY_PASSWORD=' + (New-Hex)));" ^
  "$tmp = [IO.Path]::GetRandomFileName();" ^
  "try { [IO.File]::WriteAllText($tmp, $text, (New-Object Text.UTF8Encoding($false)));" ^
  "try { [IO.File]::Move($tmp, '.env') } catch [IO.IOException] { if (-not [IO.File]::Exists('.env')) { throw } }" ^
  "} finally { $rng.Dispose(); [IO.File]::Delete($tmp) }"
if errorlevel 1 exit /b 1

:launch
docker compose build worker || exit /b 1
docker compose up -d --no-build || exit /b 1
docker compose exec -T worker python -m pipeline.run trigger --wait
exit /b %errorlevel%
