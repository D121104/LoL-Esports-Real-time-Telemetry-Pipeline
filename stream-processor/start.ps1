# Stream Processor startup script
# Requires: Kafka on localhost:9092, ClickHouse on localhost:8123

$env:KAFKA_BOOTSTRAP_SERVERS  = "localhost:9092"
$env:CLICKHOUSE_URL            = "jdbc:clickhouse://localhost:8123/lol_telemetry"
$env:CLICKHOUSE_USER           = "default"
$env:CLICKHOUSE_PASSWORD       = "clickhouse123"

$jvmArgs = @(
    "--add-opens=java.base/java.util=ALL-UNNAMED",
    "--add-opens=java.base/java.lang=ALL-UNNAMED",
    "--add-opens=java.base/java.lang.reflect=ALL-UNNAMED",
    "--add-opens=java.base/java.io=ALL-UNNAMED",
    "-jar", "$PSScriptRoot\target\stream-processor-1.0.0-SNAPSHOT.jar"
)

$proc = Start-Process java `
    -ArgumentList $jvmArgs `
    -RedirectStandardOutput "$PSScriptRoot\..\stream.stdout.log" `
    -RedirectStandardError  "$PSScriptRoot\..\stream.stderr.log" `
    -PassThru

Write-Host "Stream Processor started with PID=$($proc.Id)"
Write-Host "Stdout log: stream.stdout.log"
Write-Host "Stderr log: stream.stderr.log"
