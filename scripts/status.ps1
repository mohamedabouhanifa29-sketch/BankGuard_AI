. "$PSScriptRoot/common.ps1"
Invoke-BankCompose --profile full ps
Invoke-BankCompose run --rm job ingestion/cdc.py check
Invoke-BankCompose exec -T kafka /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server kafka:9092 --topic 'transactions.*'
docker stats --no-stream --format '{{.Name}} {{.CPUPerc}} {{.MemUsage}}' | Select-String bankguard | ForEach-Object {$_.Line}
