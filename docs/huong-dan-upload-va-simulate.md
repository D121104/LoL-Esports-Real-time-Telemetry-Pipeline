# Data Pipeline — Upload & Simulation Guide

> **Pipeline Flow:** `Riot API / S3` → `Ingestion Service` → `Kafka` → `Flink` → `ClickHouse` → `Grafana`

---

## Table of Contents

- [Timeline JSON Format](#timeline-json-format)
- [Supported Event Types](#supported-event-types)
- [S3 File Naming Convention](#s3-file-naming-convention)
- [Step-by-step Guide](#step-by-step-guide)
- [End-to-end Script](#end-to-end-script)
- [Troubleshooting](#troubleshooting)
- [Reference](#reference)

---

## Timeline JSON Format

Each match is a single JSON file following the **Riot Games Match Timeline API v5** specification.

> **Note:** Files downloaded from the Riot Developer Portal include an extra wrapper layer (`data.data.metadata/info`). The ingestion service auto-detects and handles both formats.

### Standard Structure

```json
{
  "metadata": {
    "matchId": "KR_7123456789",
    "dataVersion": "2",
    "participants": ["puuid1", "puuid2", "...", "puuid10"]
  },
  "info": {
    "frameInterval": 60000,
    "endOfGameResult": "GameComplete",
    "frames": [
      {
        "timestamp": 0,
        "participantFrames": {
          "1": {
            "participantId": 1,
            "totalGold": 500,
            "currentGold": 500,
            "level": 1,
            "xp": 0,
            "minionsKilled": 0,
            "jungleMinionsKilled": 0,
            "position": { "x": 1200, "y": 1400 },
            "championStats": { "health": 580, "armor": 21, "attackDamage": 52 },
            "damageStats": { "totalDamageDone": 0, "totalDamageTaken": 0 }
          }
        },
        "events": [ ... ]
      }
    ]
  }
}
```

> **Important:** `participantFrames` does NOT include a `teamId` field.
> Convention: **participantId 1–5 = Blue (teamId 100)**, **6–10 = Red (teamId 200)**

---

## Supported Event Types

| Event Type | Description | Key Fields |
|---|---|---|
| `CHAMPION_KILL` | Champion killed | `killerId`, `victimId`, `assistingParticipantIds`, `bounty`, `killStreakLength` |
| `CHAMPION_SPECIAL_KILL` | First blood, multi-kill | `killType` (`KILL_FIRST_BLOOD`, `KILL_MULTI`), `killerId` |
| `ELITE_MONSTER_KILL` | Dragon, Baron, Herald | `killerTeamId`, `monsterType`, `monsterSubType` |
| `BUILDING_KILL` | Tower / Inhibitor destroyed | `teamId` (owner), `buildingType`, `towerType`, `laneType` |
| `TURRET_PLATE_DESTROYED` | Turret plate gold | `killerId`, `teamId`, `laneType` |
| `WARD_PLACED` / `WARD_KILL` | Vision control | `wardType`, `creatorId` / `killerId` |
| `ITEM_PURCHASED` / `ITEM_SOLD` | Item transactions | `participantId`, `itemId` |
| `ITEM_UNDO` | Purchase reverted | `beforeId`, `afterId`, `goldGain` |
| `LEVEL_UP` | Champion level up | `participantId`, `level` |
| `SKILL_LEVEL_UP` | Ability ranked up | `participantId`, `skillSlot`, `levelUpType` |
| `GAME_END` | Match concluded | `winningTeam` (100=Blue, 200=Red), `gameId` |

> **Note on kill types:** `CHAMPION_KILL` events do NOT include a `killType` field — the ingestion service derives it from `killStreakLength` and assist count (Solo, Assist, Double, Triple, Quadra, Ace).

---

## S3 File Naming Convention

```
s3://lol-telemetry-data/raw/lck/<YEAR>/match_timeline_<MATCH_ID>.json
```

**Example:**
```
s3://lol-telemetry-data/raw/lck/2024/match_timeline_KR_8195676364.json
```

---

## Step-by-step Guide

### Step 1 — Prepare the timeline file

**Option A: Extract from Riot Developer Portal file (wrapper format)**

```powershell
cd E:\DE\lol-stream
powershell -File "data\scripts\extract_timeline.ps1"
```

**Option B: Use a standard Riot API response**

If the file already has `{ "metadata": {...}, "info": {...} }` structure, no extraction is needed.

**Option C: Create from template**

```powershell
$MATCH_ID = "KR_9999000001"
$src = "data\sample-matches\match_timeline_KR_8195676364.json"
$dst = "data\sample-matches\match_timeline_$MATCH_ID.json"

$json = Get-Content $src | ConvertFrom-Json
$json.metadata.matchId = $MATCH_ID
$json | ConvertTo-Json -Depth 100 | Set-Content $dst
```

### Step 2 — Upload to S3 (LocalStack)

```powershell
$MATCH_ID = "KR_8195676364"

docker exec lol-localstack awslocal s3 cp `
  /tmp/sample-matches/match_timeline_$MATCH_ID.json `
  s3://lol-telemetry-data/raw/lck/2024/match_timeline_$MATCH_ID.json

# Verify
docker exec lol-localstack awslocal s3 ls s3://lol-telemetry-data/raw/lck/2024/
```

> LocalStack mounts `data/sample-matches` → `/tmp/sample-matches` inside the container.

### Step 3 — Trigger simulation

```powershell
# Real-time simulation (events streamed with delay between frames)
Invoke-RestMethod -Method POST `
  -Uri "http://localhost:8081/api/v1/ingestion/simulate/s3?prefix=raw/lck/2024/"

# Fast mode (all events sent immediately — for testing)
Invoke-RestMethod -Method POST `
  -Uri "http://localhost:8081/api/v1/ingestion/simulate/fast?prefix=raw/lck/2024/"
```

### Step 4 — Verify data in ClickHouse

Wait ~10 seconds for Flink to flush, then:

```powershell
$MATCH_ID = "KR_8195676364"
$tables = @("match_gold_diff","match_kill_events","match_win_probability","kill_participation","match_summary")

$tables | ForEach-Object {
    $count = docker exec lol-clickhouse clickhouse-client `
      --password clickhouse123 `
      --query "SELECT count() FROM lol_telemetry.$_ WHERE match_id = '$MATCH_ID'"
    [PSCustomObject]@{ Table = $_; Rows = "$count".Trim() }
} | Format-Table -AutoSize
```

**Expected output:**

| Table | Rows |
|---|---|
| `match_gold_diff` | 15–30+ |
| `match_kill_events` | 30–60+ |
| `match_win_probability` | 15–30+ |
| `kill_participation` | 10 |
| `match_summary` | 1 |

### Step 5 — View Grafana dashboard

1. Open **http://localhost:3000** → login `admin` / `admin123`
2. Navigate to **Dashboards → LoL Esports - Real-time Telemetry Dashboard**
3. Select match from the dropdown

---

## End-to-end Script

```powershell
# ========================================
# Full pipeline test — single command
# ========================================
$MATCH_ID = "KR_8195676364"

# 1. Upload to S3
docker exec lol-localstack awslocal s3 cp `
  /tmp/sample-matches/match_timeline_$MATCH_ID.json `
  s3://lol-telemetry-data/raw/lck/2024/match_timeline_$MATCH_ID.json
Write-Host "[1/4] Uploaded to S3"

# 2. Simulate
$result = Invoke-RestMethod -Method POST `
  -Uri "http://localhost:8081/api/v1/ingestion/simulate/fast?prefix=raw/lck/2024/"
Write-Host "[2/4] Simulation: $($result.message) — $($result.result.totalEventsSent) events"

# 3. Wait for Flink
Write-Host "[3/4] Waiting 15s for Flink to process..."
Start-Sleep 15

# 4. Verify
Write-Host "[4/4] ClickHouse:"
@("match_gold_diff","match_kill_events","match_win_probability","kill_participation","match_summary") | ForEach-Object {
    $count = docker exec lol-clickhouse clickhouse-client `
      --password clickhouse123 `
      --query "SELECT count() FROM lol_telemetry.$_ WHERE match_id = '$MATCH_ID'"
    Write-Host "  $_ : $("$count".Trim()) rows"
}

Write-Host "`nDone — Dashboard: http://localhost:3000"
```

---

## Troubleshooting

| Symptom | Cause | Fix |
|---|---|---|
| All tables show 0 rows | Stream processor not running | `docker compose up -d stream-processor` |
| `match_kill_events` = 0 | Deserialization type mismatch | Rebuild stream-processor with latest code |
| `match_summary` = 0 | Kill events stream failure cascades | Fix kill events first, then re-simulate |
| S3 parse failure | File in wrapper format | Run `extract_timeline.ps1` or use standard format |
| Ingestion API returns 500 | LocalStack not ready | `docker restart lol-localstack && sleep 10` |
| Gold diff = 0 every frame | Missing participantFrames | Verify JSON has `participantFrames` with 10 players |
| Winner shows wrong team | `GAME_END` event missing or `winningTeam` incorrect | Check `match-events` topic in Kafka UI |

### Viewing Logs

```powershell
# Ingestion service
docker logs lol-ingestion-service -f --tail 50

# Stream processor (Flink)
docker logs lol-stream-processor -f --tail 50

# ClickHouse
docker logs lol-clickhouse -f --tail 50
```

---

## Reference

### Service Endpoints

| Service | URL | Credentials |
|---|---|---|
| Ingestion API | `http://localhost:8081` | — |
| Grafana | `http://localhost:3000` | `admin` / `admin123` |
| Kafka UI | `http://localhost:8090` | — |
| ClickHouse HTTP | `http://localhost:8123` | `default` / `clickhouse123` |
| LocalStack S3 | `http://localhost:4566` | `test` / `test` |

### Kafka Topics

| Topic | Content | Key Fields |
|---|---|---|
| `gold-updates` | Gold snapshot per frame (1 min) | `teamBlueGold`, `teamRedGold`, `goldDiff` |
| `kill-events` | Champion kill events | `killerId`, `victimId`, `assistingParticipantIds`, `killType` |
| `match-events` | All event types (raw) | `eventType` + type-specific fields |

### ClickHouse Tables

| Table | Engine | Description |
|---|---|---|
| `match_gold_diff` | MergeTree | Per-frame gold differential |
| `match_kill_events` | MergeTree | Individual kill records with type classification |
| `match_win_probability` | MergeTree | Win probability per frame |
| `kill_participation` | ReplacingMergeTree | KDA and KP% per player (10 rows/match) |
| `match_summary` | ReplacingMergeTree | Match result: winner, objectives, duration |
| `mv_gold_diff_per_minute` | MaterializedView | Pre-aggregated gold by minute |
