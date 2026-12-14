param([switch]$Full,[int]$Rate=10,[int]$Limit=100)
. "$PSScriptRoot/common.ps1"
& "$PSScriptRoot/start.ps1"
& "$PSScriptRoot/train.ps1" -Promote
Invoke-BankCompose up -d grafana monitor
foreach ($i in 1..2) {
 Invoke-BankCompose run --rm job ingestion/cdc.py $Rate $Limit
 Start-Sleep -Seconds 8
 Invoke-BankCompose run --rm job spark/main.py once
 Invoke-BankCompose exec -T db psql -U postgres -c 'select count(*),count(distinct transaction_id),sum(amount),sum(prediction),sum(confirmed) from serving.fact_transactions; select * from serving.gold_data_quality_metrics'
 if ($i -eq 1) {
  Invoke-BankCompose restart connect
  Invoke-BankCompose up -d --wait connect
  Invoke-BankCompose run --rm job ingestion/cdc.py
 }
}
if ($Full) {Invoke-BankCompose --profile full up -d}
& "$PSScriptRoot/status.ps1"
