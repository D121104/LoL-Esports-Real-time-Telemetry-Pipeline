# =====================================================================
# extract_timeline.ps1
# Trích xuất timeline JSON từ wrapper format (Riot Developer Portal)
# sang file chuẩn Riot Match-V5 API để upload lên S3
#
# Usage:
#   .\data\scripts\extract_timeline.ps1
#   .\data\scripts\extract_timeline.ps1 -InputFile "data\sample-matches\match_timeline_sample.json"
# =====================================================================

param(
    [string]$InputFile  = "data\sample-matches\match_timeline_sample.json",
    [string]$OutputDir  = "data\sample-matches"
)

Write-Host "==================================================" -ForegroundColor Cyan
Write-Host "  LoL Timeline Extractor" -ForegroundColor Cyan
Write-Host "  Input : $InputFile" -ForegroundColor Cyan
Write-Host "  OutDir: $OutputDir" -ForegroundColor Cyan
Write-Host "==================================================" -ForegroundColor Cyan

if (-not (Test-Path $InputFile)) {
    Write-Error "File not found: $InputFile"
    exit 1
}

Write-Host "`nReading file..." -ForegroundColor Yellow
$raw = Get-Content $InputFile -Raw -Encoding UTF8
$wrapper = $raw | ConvertFrom-Json

# Detect format
if ($null -ne $wrapper.data -and $null -ne $wrapper.data.data) {
    # Wrapper format from Riot Developer Portal
    Write-Host "Detected: WRAPPER format (data.data.metadata/info)" -ForegroundColor Green
    $timeline = $wrapper.data.data
} elseif ($null -ne $wrapper.metadata -and $null -ne $wrapper.info) {
    # Already standard format
    Write-Host "Detected: STANDARD format (metadata/info) - no extraction needed" -ForegroundColor Green
    $timeline = $wrapper
} else {
    Write-Error "Unknown JSON format. Expected either wrapper (data.data.*) or standard (metadata/info)"
    exit 1
}

# Get matchId for filename
$matchId = $timeline.metadata.matchId
if (-not $matchId) {
    Write-Error "Cannot find metadata.matchId in extracted timeline"
    exit 1
}

Write-Host "Match ID   : $matchId" -ForegroundColor Cyan
Write-Host "Frames     : $($timeline.info.frames.Count)" -ForegroundColor Cyan
Write-Host "Participants: $($timeline.metadata.participants.Count)" -ForegroundColor Cyan

# Write output
$outputFile = Join-Path $OutputDir "match_timeline_$matchId.json"
Write-Host "`nWriting to: $outputFile" -ForegroundColor Yellow
$timeline | ConvertTo-Json -Depth 100 | Set-Content $outputFile -Encoding UTF8

$sizeMB = [math]::Round((Get-Item $outputFile).Length / 1MB, 2)
Write-Host "Done! Output size: ${sizeMB} MB" -ForegroundColor Green
Write-Host "`nNext step - upload to LocalStack S3:"
Write-Host "  docker exec lol-localstack awslocal s3 cp /tmp/sample-matches/match_timeline_$matchId.json s3://lol-telemetry-data/raw/lck/2024/match_timeline_$matchId.json" -ForegroundColor DarkGray
