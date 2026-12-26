. "$PSScriptRoot/common.ps1"
Invoke-BankCompose up -d --wait db mlflow
Invoke-BankCompose run --rm --no-deps -e SOURCE=paysim job -c "from ml.model import promote; promote()"
Invoke-BankCompose run --rm --no-deps -e SOURCE=paysim -e "PYSPARK_SUBMIT_ARGS=--driver-memory 2048m pyspark-shell" job spark/main.py archive
Invoke-BankCompose run --rm --no-deps -e ARCHIVE_TEST=1 job -m pytest -q -p no:cacheprovider tests/test_archive.py
Invoke-BankCompose up -d --wait --wait-timeout 240 superset
Invoke-BankCompose exec -T superset python /bank/seed.py
python tests/interfaces/interfaces.py paysim
if ($LASTEXITCODE) {throw 'Echec du controle BI'}
