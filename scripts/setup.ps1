Set-Location "$PSScriptRoot/.."
if (!(Test-Path .env)) {
 Get-Content .env.example | ForEach-Object {
  if ($_ -match '=$') { $_ + [guid]::NewGuid().ToString('N') } else { $_ }
 } | Set-Content -Encoding Ascii .env
}
$keys = Get-Content .env
if (!($keys -match '^WORKER_TOKEN=.{24,}$')) {
 if ($keys -match '^WORKER_TOKEN=') {throw 'WORKER_TOKEN incomplet'}
 Add-Content .env -Encoding Ascii -Value ("`nWORKER_TOKEN=" + [guid]::NewGuid().ToString('N'))
}
python ingestion/data.py test
if ($LASTEXITCODE) {throw 'Echec de preparation'}
docker compose config --quiet
if ($LASTEXITCODE) {throw 'Configuration Compose invalide'}
