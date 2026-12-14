param([switch]$Promote)
. "$PSScriptRoot/common.ps1"
Invoke-BankCompose stop stream
Invoke-BankCompose run --rm job spark/main.py batch
Invoke-BankCompose run --rm job spark/main.py train
if ($Promote) {
 Invoke-BankCompose run --rm job spark/main.py promote
 Invoke-BankCompose run --rm job spark/main.py serve
}
