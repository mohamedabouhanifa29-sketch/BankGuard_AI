param([switch]$Integration,[switch]$Archive)
. "$PSScriptRoot/common.ps1"
python -m pytest tests/test_contract.py -q
if ($LASTEXITCODE) {throw 'pytest'}
if ($Integration) {Invoke-BankCompose run --rm -e INTEGRATION=1 job -m pytest -p no:cacheprovider tests/test_live.py -q}
if ($Archive) {Invoke-BankCompose run --rm --no-deps -e ARCHIVE_TEST=1 job -m pytest -p no:cacheprovider tests/test_archive.py -q}
