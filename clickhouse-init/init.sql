-- =============================================
-- LoL Esports Telemetry - ClickHouse Schema
-- =============================================

CREATE DATABASE IF NOT EXISTS lol_telemetry;

-- =============================================
-- Gold Differential Time Series
-- Stores gold difference between teams per second
-- =============================================
CREATE TABLE IF NOT EXISTS lol_telemetry.match_gold_diff
(
    match_id        String,
    game_timestamp  DateTime64(3),          -- In-game timestamp (ms)
    frame_index     UInt32,          -- Frame number
    team_blue_gold  UInt64,          -- Total gold for blue side
    team_red_gold   UInt64,          -- Total gold for red side
    gold_diff       Int64,           -- Blue - Red (positive = blue leads)
    gold_diff_pct   Float64,         -- Gold difference as percentage
    event_time      DateTime64(3),   -- Processing timestamp
    inserted_at     DateTime64(3) DEFAULT now64(3)
)
ENGINE = MergeTree()
PARTITION BY toYYYYMM(event_time)
ORDER BY (match_id, game_timestamp)
TTL toDateTime(event_time) + INTERVAL 365 DAY;

-- =============================================
-- Kill Events - Individual kill records
-- =============================================
CREATE TABLE IF NOT EXISTS lol_telemetry.match_kill_events
(
    match_id          String,
    game_timestamp    DateTime64(3),
    killer_id         UInt16,
    victim_id         UInt16,
    assisting_ids     Array(UInt16),
    kill_type         String,         -- KILL_SINGLE, KILL_MULTI, KILL_ACE
    position_x        Int32,
    position_y        Int32,
    bounty_gold       UInt32,
    killer_team       String,         -- BLUE / RED
    event_time        DateTime64(3),
    inserted_at       DateTime64(3) DEFAULT now64(3)
)
ENGINE = MergeTree()
PARTITION BY toYYYYMM(event_time)
ORDER BY (match_id, game_timestamp, killer_id);

-- =============================================
-- Kill Participation Aggregation
-- Per-player kill participation stats (updated per window)
-- =============================================
CREATE TABLE IF NOT EXISTS lol_telemetry.kill_participation
(
    match_id              String,
    window_start          UInt64,       -- Window start game timestamp
    window_end            UInt64,       -- Window end game timestamp
    participant_id        UInt16,
    player_name           String,
    team                  String,
    kills                 UInt32,
    deaths                UInt32,
    assists               UInt32,
    kill_participation    Float64,      -- (K+A) / Team Total Kills %
    kda_ratio             Float64,      -- (K+A) / max(D,1)
    event_time            DateTime64(3),
    inserted_at           DateTime64(3) DEFAULT now64(3)
)
ENGINE = ReplacingMergeTree(inserted_at)
PARTITION BY toYYYYMM(event_time)
ORDER BY (match_id, window_end, participant_id);

-- =============================================
-- Win Probability Predictions
-- Real-time win probability for each team
-- =============================================
CREATE TABLE IF NOT EXISTS lol_telemetry.match_win_probability
(
    match_id                String,
    game_timestamp          DateTime64(3),
    blue_win_probability    Float64,
    red_win_probability     Float64,
    gold_diff_feature       Float64,
    kill_diff_feature       Float64,
    tower_diff_feature      Float64,
    dragon_diff_feature     Float64,
    baron_diff_feature      Float64,
    game_duration_min       Float64,
    model_version           String,
    event_time              DateTime64(3),
    inserted_at             DateTime64(3) DEFAULT now64(3)
)
ENGINE = MergeTree()
PARTITION BY toYYYYMM(event_time)
ORDER BY (match_id, game_timestamp);

-- =============================================
-- Match Summary - Final match statistics
-- =============================================
CREATE TABLE IF NOT EXISTS lol_telemetry.match_summary
(
    match_id              String,
    match_date            Date,
    tournament            String,
    blue_team             String,
    red_team              String,
    winner                String,
    game_duration_sec     UInt32,
    total_kills           UInt32,
    blue_gold_total       UInt64,
    red_gold_total        UInt64,
    max_gold_diff         Int64,
    first_blood_team      String,
    first_tower_team      String,
    blue_dragons          UInt8,
    red_dragons           UInt8,
    blue_barons           UInt8,
    red_barons            UInt8,
    blue_towers           UInt8,
    red_towers            UInt8,
    inserted_at           DateTime64(3) DEFAULT now64(3)
)
ENGINE = ReplacingMergeTree(inserted_at)
ORDER BY (match_id);

-- =============================================
-- Materialized Views for Pre-Aggregation
-- =============================================

-- Minute-level gold diff aggregation for dashboard
CREATE MATERIALIZED VIEW IF NOT EXISTS lol_telemetry.mv_gold_diff_per_minute
ENGINE = AggregatingMergeTree()
ORDER BY (match_id, minute)
AS
SELECT
    match_id,
    intDiv(toUnixTimestamp64Milli(game_timestamp), 60000) AS minute,
    argMax(gold_diff, game_timestamp) AS gold_diff_at_minute,
    argMax(team_blue_gold, game_timestamp) AS blue_gold_at_minute,
    argMax(team_red_gold, game_timestamp) AS red_gold_at_minute,
    max(event_time) AS last_updated
FROM lol_telemetry.match_gold_diff
GROUP BY match_id, minute;
