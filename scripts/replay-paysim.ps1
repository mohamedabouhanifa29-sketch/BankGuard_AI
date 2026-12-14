param([int]$Rate=100,[int]$Limit=100,[int]$Offset=0)
. "$PSScriptRoot/common.ps1"
$jobArgs=@('run','--rm','--no-deps','-e','SOURCE=paysim','-e','ARCHIVE_REPLAY=1','job')
Invoke-BankCompose @jobArgs ingestion/cdc.py
foreach ($i in 1..2) {
 Invoke-BankCompose @jobArgs ingestion/cdc.py $Rate $Limit $Offset
}
Start-Sleep -Seconds 8
Invoke-BankCompose @jobArgs spark/replay_archive.py
Invoke-BankCompose exec -T kafka /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server kafka:9092 --topic 'paysim.*'
