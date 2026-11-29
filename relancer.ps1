$ErrorActionPreference = 'Stop'
Set-Location -LiteralPath $PSScriptRoot
function Invoke-Docker {
    & docker @args
    if ($LASTEXITCODE -ne 0) { throw "Échec de la commande Docker (code $LASTEXITCODE)." }
}
if (-not (Test-Path .env)) {
    $secret = [Guid]::NewGuid().ToString('N') + [Guid]::NewGuid().ToString('N')
    "MINIO_ROOT_USER=jalonlocal`nMINIO_ROOT_PASSWORD=$secret" | Set-Content -Encoding ascii .env
}
Invoke-Docker info --format '{{.ServerVersion}}'
Invoke-Docker compose build jupyter
Invoke-Docker compose run --rm --no-deps jupyter python data/producer.py --mode file --n 50000 --seed 42 --output data/orders_history.jsonl
Invoke-Docker compose up -d spark-master spark-worker-1 spark-worker-2 kafka minio jupyter
Invoke-Docker compose run --rm mc
$ready = $false
for ($i = 0; $i -lt 30; $i++) {
    & docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --list 2>$null | Out-Null
    if ($LASTEXITCODE -eq 0) { $ready = $true; break }
    Start-Sleep -Seconds 2
}
if (-not $ready) { throw 'Kafka ne répond pas.' }
Invoke-Docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --create --if-not-exists --topic orders --partitions 3 --replication-factor 1
$runName = 'docker-' + (Get-Date -Format 'yyyyMMdd-HHmmss')
$relativePath = "preuves/$runName"
New-Item -ItemType Directory -Force $relativePath | Out-Null
Invoke-Docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --describe --topic orders | Out-File -Encoding utf8 "$relativePath/01_topic_orders.txt"
$cluster = Invoke-RestMethod -Uri 'http://localhost:8080/json/'
if ($cluster.aliveworkers -ne 2) { throw "Workers actifs : $($cluster.aliveworkers) / 2" }
$cluster | ConvertTo-Json -Depth 8 | Out-File -Encoding utf8 "$relativePath/01_master.json"
foreach ($part in 1..3) {
    Invoke-Docker compose exec -T -e "EVIDENCE_DIR=/projet/$relativePath" jupyter python "src/partie$part.py"
}
Invoke-Docker compose run --rm --entrypoint /bin/sh mc -ec 'mc alias set local http://minio:9000 "$MINIO_ROOT_USER" "$MINIO_ROOT_PASSWORD" >/dev/null && mc ls --recursive local/lake/' | Out-File -Encoding utf8 "$relativePath/03_lake.txt"
Write-Host "Résultats de cette exécution dans $relativePath"

