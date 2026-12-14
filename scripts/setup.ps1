Set-Location "$PSScriptRoot/.."
if (!(Test-Path .env)) {
 Get-Content .env.example | ForEach-Object {
  if ($_ -match '=$') { $_ + [guid]::NewGuid().ToString('N') } else { $_ }
 } | Set-Content -Encoding Ascii .env
}
python ingestion/data.py test
if ($LASTEXITCODE) {throw 'Echec de preparation'}
docker compose config --quiet
if ($LASTEXITCODE) {throw 'Configuration Compose invalide'}
