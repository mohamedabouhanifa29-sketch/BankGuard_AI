Set-Location "$PSScriptRoot/.."
function Invoke-BankCompose {
 docker compose @args
 if ($LASTEXITCODE -ne 0) {throw "Echec Compose $args"}
}
