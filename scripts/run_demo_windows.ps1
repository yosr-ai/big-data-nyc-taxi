# Script PowerShell de demonstration bout en bout sous Windows + Docker Desktop
$ErrorActionPreference = "Stop"
[Console]::OutputEncoding = [System.Text.Encoding]::UTF8

function Invoke-Checked {
    param(
        [Parameter(Mandatory = $true)][scriptblock]$Command,
        [Parameter(Mandatory = $true)][string]$ErrorMessage
    )
    & $Command
    if ($LASTEXITCODE -ne 0) {
        throw "$ErrorMessage (code de sortie $LASTEXITCODE)"
    }
}

Write-Host "=== 0. Verification de Docker Desktop et .env ===" -ForegroundColor Cyan
if (!(Test-Path ".env") -and (Test-Path ".env.example")) {
    Copy-Item ".env.example" ".env"
    Write-Host "[OK] Fichier .env cree depuis .env.example" -ForegroundColor Yellow
}

$prevErrorAction = $ErrorActionPreference
$ErrorActionPreference = "Continue"
docker info 2>$null | Out-Null
$dockerExitCode = $LASTEXITCODE
$ErrorActionPreference = $prevErrorAction

if ($dockerExitCode -ne 0) {
    Write-Error (
        "Docker Desktop n'est pas demarre ou le moteur Linux n'est pas pret.`n" +
        "1. Lancez Docker Desktop depuis le menu Demarrer.`n" +
        "2. Attendez que le statut affiche 'Engine running' (conteneurs Linux).`n" +
        "3. Relancez .\scripts\run_demo_windows.ps1"
    )
    exit 1
}

Write-Host "=== 1. Demarrage de la stack Docker (Hadoop HDFS/YARN + Kafka KRaft + Consumer + Dashboard) ===" -ForegroundColor Cyan
Invoke-Checked { docker compose up -d --build } "Echec du demarrage de la stack Docker"

Write-Host "=== 2. Generation du jeu de demonstration et controle (Jan-Fev + Mars 2025) ===" -ForegroundColor Cyan
Invoke-Checked { docker compose run --rm python-tools python /workspace/data-prep/generate_control_datasets.py } "Echec de generation des donnees de demonstration"

Write-Host "=== 3. Compilation & Tests unitaires Java MapReduce (MR1 + MR2) ===" -ForegroundColor Cyan
Invoke-Checked { docker compose exec -T hadoop-client bash /workspace/scripts/01_build_java.sh } "Echec de compilation ou des tests Java"

Write-Host "=== 4. Chargement HDFS et execution MR1 + MR2 ===" -ForegroundColor Cyan
Invoke-Checked { docker compose exec -T hadoop-client bash /workspace/scripts/02_prepare_hdfs.sh } "Echec de preparation HDFS"
Invoke-Checked { docker compose exec -T hadoop-client bash /workspace/scripts/03_run_mr1.sh run_2025_v1 } "Echec du job MR1 (si run_2025_v1 existe deja, faites 'docker compose down -v' avant de relancer)"
Invoke-Checked { docker compose exec -T hadoop-client bash /workspace/scripts/04_run_mr2.sh run_2025_v1 } "Echec du job MR2"

Write-Host "=== 5. Creation du topic Kafka et lancement du rejeu temporel Mars 2025 ===" -ForegroundColor Cyan
Invoke-Checked { docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --if-not-exists --topic nyc-taxi-trips --partitions 3 --replication-factor 1 } "Echec de creation du topic Kafka"
Invoke-Checked { docker compose run --rm python-tools python /workspace/speed-layer/replayer.py --input-csv /workspace/data/prepared/replay/replay_march_2025.csv --speed-factor 3600 --session-id session_mars_01 --inject-late-test } "Echec du rejeu Kafka"

Write-Host "=== 6. Validation des tests Python (T06, T07, T08, T10) ===" -ForegroundColor Cyan
Invoke-Checked { docker compose run --rm python-tools pytest -v /workspace/tests/test_speed_and_rules.py } "Echec des tests Python"

Write-Host "`n[TERMINE] Ouvrez le tableau de bord sur : http://localhost:8501" -ForegroundColor Green
Write-Host "HDFS NameNode UI : http://localhost:9870 | YARN ResourceManager UI : http://localhost:8088" -ForegroundColor Green
