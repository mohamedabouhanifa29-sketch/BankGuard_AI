. "$PSScriptRoot/common.ps1"
& "$PSScriptRoot/setup.ps1"
Invoke-BankCompose build job
Invoke-BankCompose up -d --wait db kafka connect mlflow
Invoke-BankCompose run --rm job ingestion/cdc.py
