# Idempotent creation of Kafka topics for Panier Abandon (B1 & B2)
$ErrorActionPreference = "Stop"

$EnvFile = if (Test-Path ".env") { ".env" } else { ".env.example" }

$Topics = @(
    @{ Name = "ecommerce.raw.events"; Partitions = 3; RetentionMs = 604800000 },
    @{ Name = "ecommerce.dlq.events"; Partitions = 1; RetentionMs = 1209600000 },
    @{ Name = "cdc.public.products"; Partitions = 1; RetentionMs = 604800000 }
)

foreach ($t in $Topics) {
    Write-Host "Creating topic '$($t.Name)' (partitions=$($t.Partitions))..." -ForegroundColor Cyan
    docker compose --env-file $EnvFile exec -T kafka /opt/kafka/bin/kafka-topics.sh `
        --bootstrap-server kafka:9092 `
        --create --if-not-exists `
        --topic $t.Name `
        --partitions $t.Partitions `
        --replication-factor 1 `
        --config "retention.ms=$($t.RetentionMs)"
    if ($LASTEXITCODE -ne 0) {
        throw "Failed to create topic $($t.Name)"
    }
}

Write-Host "`nActive Kafka topics:" -ForegroundColor Green
docker compose --env-file $EnvFile exec -T kafka /opt/kafka/bin/kafka-topics.sh `
    --bootstrap-server kafka:9092 --list
