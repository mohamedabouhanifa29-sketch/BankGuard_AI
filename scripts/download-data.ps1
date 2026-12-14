param([string]$Csv)
Set-Location "$PSScriptRoot/.."
if ($Csv) {python ingestion/data.py paysim $Csv} else {python ingestion/data.py paysim}
if ($LASTEXITCODE) { throw 'Import PaySim incomplet' }
