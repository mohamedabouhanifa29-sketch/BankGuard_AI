param([switch]$Resume,[switch]$SkipBatch,[double]$NegativeFraction=1.0)
. "$PSScriptRoot/common.ps1"
if (!(Test-Path data/ready/paysim.json)) { & "$PSScriptRoot/download-data.ps1" }
if ($NegativeFraction -le 0 -or $NegativeFraction -gt 1) { throw 'Fraction hors limites' }
$ratio=$NegativeFraction.ToString([System.Globalization.CultureInfo]::InvariantCulture)
Invoke-BankCompose up -d --wait db mlflow
$jobArgs=@('run','--rm','--no-deps','-e','SOURCE=paysim','-e','PYSPARK_SUBMIT_ARGS=--driver-memory 2048m pyspark-shell','-e',"TRAIN_NEGATIVE_FRACTION=$ratio",'job','spark/main.py')
if (!$SkipBatch) {
 if ($Resume) { Invoke-BankCompose @jobArgs resume } else { Invoke-BankCompose @jobArgs batch }
}
Invoke-BankCompose @jobArgs verify
Invoke-BankCompose @jobArgs train
