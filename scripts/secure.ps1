. "$PSScriptRoot/common.ps1"
# Run after first publication. Preserve historical account hashes.
$existing = Get-Content .env
$secretNames = 'BG_STREAM_PASSWORD','BG_MONITOR_PASSWORD','BG_INGEST_PASSWORD','BG_GRAFANA_PASSWORD','BG_CDC_PASSWORD','WORKER_TOKEN'
$updates = @()
foreach ($name in $secretNames) {
 if (!($existing -match "^$name=")) { $updates += "$name=$([guid]::NewGuid().ToString('N'))" }
}
foreach ($entry in 'STREAM_ROLE=bg_stream','MONITOR_ROLE=bg_monitor','METRICS_ROLE=bg_grafana') {
 if (!($existing -match ('^'+$entry.Split('=')[0]+'='))) {$updates += $entry}
}
if (!($existing -match '^ACCOUNT_KEY=')) {
 $key = ($existing -match '^BI_PASSWORD=')[0].Substring(12)
 if ($key.Length -lt 16) {throw 'Missing existing BI key'}
 $updates += "ACCOUNT_KEY=$key"
}
if ($updates.Count) {Add-Content -LiteralPath .env -Encoding Ascii -Value (@('')+$updates)}
$settings = Get-Content .env
$prior = ($settings -match '^BI_PASSWORD=')[0].Substring(12)
if ($settings -contains "ACCOUNT_KEY=$prior") {
 $changed = [guid]::NewGuid().ToString('N')
 $settings -replace '^BI_PASSWORD=.*$',"BI_PASSWORD=$changed" | Set-Content -LiteralPath .env -Encoding Ascii
}
Invoke-BankCompose run --rm --no-deps job scripts/provision.py
Invoke-BankCompose run --rm --no-deps job ingestion/cdc.py
Invoke-BankCompose up -d --no-deps monitor stream grafana superset
