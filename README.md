# LoL Esports — Real-time Telemetry Pipeline

[![Java 21](https://img.shields.io/badge/Java-21-ED8B00?logo=openjdk&logoColor=white)](https://openjdk.org/)
[![Spring Boot 3.2](https://img.shields.io/badge/Spring%20Boot-3.2-6DB33F?logo=springboot&logoColor=white)](https://spring.io/projects/spring-boot)
[![Apache Kafka](https://img.shields.io/badge/Kafka-KRaft-231F20?logo=apachekafka&logoColor=white)](https://kafka.apache.org/)
[![Apache Flink](https://img.shields.io/badge/Flink-1.18-E6526F?logo=apacheflink&logoColor=white)](https://flink.apache.org/)
[![ClickHouse](https://img.shields.io/badge/ClickHouse-24.1-FFCC01?logo=clickhouse&logoColor=black)](https://clickhouse.com/)
[![Grafana](https://img.shields.io/badge/Grafana-10.3-F46800?logo=grafana&logoColor=white)](https://grafana.com/)
[![Docker](https://img.shields.io/badge/Docker-Compose-2496ED?logo=docker&logoColor=white)](https://docs.docker.com/compose/)

---

## Overview

A high-performance data engineering pipeline that ingests, processes, and visualizes telemetry data from professional **League of Legends** matches in real-time.

The system replays match timelines from the Riot Games API (or S3 storage), streams thousands of events per second through Kafka, computes analytics with Flink, and renders live dashboards on Grafana — all containerized and orchestrated with Docker Compose.

### What It Does

| Capability | Description |
|---|---|
| **Gold Differential** | Tracks per-frame gold advantage between Blue/Red teams |
| **Kill Events** | Records every champion kill with derived kill types (Solo, Assist, Double, Triple, Quadra, Ace) |
| **Kill Participation** | Computes KDA and kill participation % per player |
| **Win Probability** | Predicts real-time win probability using logistic regression on gold differential |
| **Match Summary** | Aggregates winner, objectives (dragons, barons, towers), duration, and first blood |

---

## Architecture

```
 ┌──────────────┐      ┌───────────────────────┐      ┌───────────────────────┐
 │ DATA SOURCES │      │    STREAMING LAYER     │      │   PROCESSING LAYER    │
 │              │      │                       │      │                       │
 │  Riot API ───┼──┐   │  ┌─────────────────┐  │      │  ┌─────────────────┐  │
 │              │  ├──▶│  │  Apache Kafka    │  │─────▶│  │  Apache Flink   │  │
 │  S3 / Local- │  │   │  │  (KRaft mode)   │  │      │  │                 │  │
 │  Stack    ───┼──┘   │  │                 │  │      │  │  5 Stream Jobs  │  │
 │              │      │  │  match-events   │  │      │  │  • GoldDiff     │  │
 └──────────────┘      │  │  gold-updates   │  │      │  │  • KillEvents   │  │
        │              │  │  kill-events    │  │      │  │  • KillPartic.  │  │
        │              │  │  win-probability│  │      │  │  • WinProb      │  │
 ┌──────▼───────┐      │  │  match-aggreg.  │  │      │  │  • MatchSummary │  │
 │  INGESTION   │      │  └─────────────────┘  │      │  └────────┬────────┘  │
 │  SERVICE     │      └───────────────────────┘      └───────────┼───────────┘
 │ (Spring Boot)│                                                 │
 │  Port: 8081  │      ┌───────────────────────┐      ┌───────────▼───────────┐
 └──────────────┘      │    VISUALIZATION      │      │    STORAGE LAYER      │
                       │                       │      │                       │
                       │  Grafana  ◀───────────┼──────│  ClickHouse (OLAP)    │
                       │  Port: 3000           │      │  Port: 8123           │
                       │                       │      │                       │
                       │  12-panel dashboard   │      │  PostgreSQL (Meta)    │
                       │  with match selector  │      │  Port: 5432           │
                       └───────────────────────┘      └───────────────────────┘
```

---

## Tech Stack

| Layer | Technology | Purpose |
|---|---|---|
| **Ingestion** | Spring Boot 3.2, WebFlux | REST API, Riot API client, S3 fetcher, Kafka producer |
| **Messaging** | Apache Kafka (KRaft) | Event streaming with 6-partition topics, idempotent producer |
| **Processing** | Apache Flink 1.18 | 5 stateful stream processing jobs with checkpointing |
| **OLAP** | ClickHouse 24.1 | Columnar analytics with ReplacingMergeTree & materialized views |
| **Metadata** | PostgreSQL 16 | Match/team/player metadata storage |
| **Cloud** | LocalStack 3.2 | AWS S3 & DynamoDB emulation for local development |
| **Infra** | Docker Compose, Terraform | One-command deployment, Infrastructure as Code |
| **Visualization** | Grafana 10.3 | 12-panel real-time dashboard with ClickHouse datasource |
| **Resilience** | Resilience4j | Retry, rate limiting, circuit breaker for Riot API calls |

---

## Project Structure

```
lol-stream/
├── docker-compose.yml              # Full stack orchestration (10 services)
├── .env.example                    # Environment variables template
│
├── ingestion-service/              # Spring Boot — Data Ingestion & Simulation
│   ├── Dockerfile
│   └── src/main/java/.../ingestion/
│       ├── controller/             #   REST endpoints (ApiResponse pattern)
│       ├── dto/                    #   ApiResponse, SimulationResult, etc.
│       ├── exception/              #   ErrorCode, AppException, GlobalExceptionHandler
│       ├── model/                  #   Riot Match-V5 timeline models
│       ├── producer/               #   Idempotent Kafka producer (acks=all)
│       ├── service/                #   S3DataFetcher, MatchSimulator, DataValidator
│       └── config/                 #   AWS, Kafka, Resilience4j configuration
│
├── stream-processor/               # Apache Flink — Real-time Processing
│   ├── Dockerfile
│   └── src/main/java/.../stream/
│       ├── job/                    #   GoldDiff, KillEvents, KillParticipation,
│       │                           #   WinProbability, MatchSummary
│       ├── model/                  #   Stream event POJOs
│       └── sink/                   #   Generic ClickHouse batch sink
│
├── metadata-service/               # Spring Boot — Metadata CRUD
│
├── clickhouse-init/                # DDL: tables, materialized views
│   └── init.sql
│
├── grafana/                        # Dashboard provisioning
│   └── provisioning/
│       ├── dashboards/
│       │   └── lol-telemetry.json  #   12-panel dashboard definition
│       └── datasources/
│           └── clickhouse.yml
│
├── terraform/                      # Infrastructure as Code
│   ├── main.tf                     #   S3 bucket, DynamoDB table
│   └── variables.tf
│
└── data/
    └── sample-matches/             # Sample Riot API timeline data
```

---

## Quick Start

### Prerequisites

- Docker Desktop with Docker Compose v2
- (Optional) Maven 3.9+ and JDK 21 for local development

### 1. Start the entire stack

```bash
docker compose up -d --build
```

This will build and start all 10 services:

| Container | Port | Description |
|---|---|---|
| `lol-ingestion-service` | 8081 | REST API for ingestion & simulation |
| `lol-stream-processor` | — | Flink jobs (embedded, no exposed port) |
| `lol-kafka` | 9092 | Kafka broker (KRaft mode) |
| `lol-kafka-ui` | 8090 | Kafka topic management UI |
| `lol-clickhouse` | 8123 | ClickHouse OLAP database |
| `lol-postgres` | 5432 | PostgreSQL metadata store |
| `lol-localstack` | 4566 | AWS S3/DynamoDB emulation |
| `lol-grafana` | 3000 | Visualization dashboard |

### 2. Trigger a simulation

```bash
# Real-time simulation (plays events at configurable speed)
curl -X POST "http://localhost:8081/api/v1/ingestion/simulate/s3?prefix=raw/lck/2024/"

# Fast mode (bulk send all events immediately)
curl -X POST "http://localhost:8081/api/v1/ingestion/simulate/fast?prefix=raw/lck/2024/"
```

### 3. View the dashboard

Open **http://localhost:3000** (login: `admin` / `admin123`)

Select a match from the dropdown and watch real-time updates across all panels.

---

## API Reference

All endpoints return standardized `ApiResponse<T>` format:

```json
{
  "code": 1000,
  "message": "OK",
  "result": { ... }
}
```

### Ingestion Service — `http://localhost:8081`

| Method | Endpoint | Description |
|---|---|---|
| `GET` | `/api/v1/ingestion/status` | Pipeline status (running state, events sent) |
| `GET` | `/api/v1/ingestion/matches?prefix=raw/` | List match files in S3 |
| `POST` | `/api/v1/ingestion/simulate/s3` | Simulate from S3 stored timelines |
| `POST` | `/api/v1/ingestion/simulate/fast` | Fast-mode bulk processing |
| `POST` | `/api/v1/ingestion/simulate/riot-api` | Fetch & simulate from Riot API |
| `POST` | `/api/v1/ingestion/ingest/match` | Download match to S3 |
| `POST` | `/api/v1/ingestion/ingest/player` | Ingest player's recent matches |
| `POST` | `/api/v1/ingestion/ingest/player/simulate` | Full pipeline: Riot API → S3 → Kafka |

---

## Grafana Dashboard

The dashboard is organized into 4 rows with 12 panels:

| Row | Panels |
|---|---|
| **Match Overview** | 🏆 Winner, 💀 Total Kills, 📈 Max Gold Diff, 💰 Team Gold, 🔵🔴 Objectives |
| **Timeline Charts** | ⚔️ Gold Difference Timeline, 📈 Win Probability Difference |
| **Analysis** | 📊 Gold Per Minute, 🏆 Win Probability Gauge, 🎯 Pipeline Stats |
| **Player Stats** | 🎮 Kill Participation (KDA table), 💀 Kill Events Feed |

---

## Kafka Topics

| Topic | Partitions | Producer | Consumers |
|---|---|---|---|
| `match-events` | 6 | Ingestion | MatchSummaryJob |
| `gold-updates` | 6 | Ingestion | GoldDiffJob, WinProbabilityJob, MatchSummaryJob |
| `kill-events` | 6 | Ingestion | KillEventsJob, KillParticipationJob, MatchSummaryJob |
| `match-aggregated` | 3 | — | Reserved |
| `win-probability` | 3 | — | Reserved |

---

## ClickHouse Tables

| Table | Engine | Description |
|---|---|---|
| `match_gold_diff` | MergeTree | Per-frame gold data with Blue/Red breakdown |
| `match_kill_events` | MergeTree | Individual kill records with type classification |
| `match_win_probability` | MergeTree | Win probability predictions per frame |
| `kill_participation` | ReplacingMergeTree | KDA and kill participation % per player |
| `match_summary` | ReplacingMergeTree | Aggregated match results (winner, objectives) |
| `mv_gold_diff_per_minute` | MaterializedView | Pre-aggregated gold stats by minute |

---

## Development

### Build services locally

```bash
# Ingestion Service
cd ingestion-service && mvn clean package -DskipTests

# Stream Processor
cd stream-processor && mvn clean package -DskipTests
```

### Rebuild a single Docker service

```bash
docker compose up -d --build ingestion-service
docker compose up -d --build stream-processor
```

### View logs

```bash
docker compose logs -f ingestion-service
docker compose logs -f stream-processor
```

### Environment Variables

Copy `.env.example` to `.env` and configure:

```env
RIOT_API_KEY=RGAPI-your-key-here
```

---

## Key Design Decisions

| Decision | Rationale |
|---|---|
| **Kafka KRaft mode** | Eliminates Zookeeper dependency, simpler single-node setup |
| **Idempotent producer** (`acks=all`) | Guarantees exactly-once delivery semantics |
| **Flink checkpointing** (10s) | Fault tolerance with automatic state recovery |
| **ClickHouse ReplacingMergeTree** | Supports upsert semantics for summary tables |
| **`participantId` convention** | 1–5 = Blue team, 6–10 = Red team (Riot API standard) |
| **Derived kill types** | Riot API doesn't include `killType` in CHAMPION_KILL events — derived from `killStreakLength` and assist count |
| **ApiResponse pattern** | Standardized error handling with `ErrorCode` enum and `GlobalExceptionHandler` |
| **Multi-stage Dockerfile** | Maven build cache + minimal JRE runtime image |
| **JDK 21 `--add-opens`** | Required for Flink Kryo serializer compatibility |
# LoL-Esports---Real-time-Telemetry-Pipeline
