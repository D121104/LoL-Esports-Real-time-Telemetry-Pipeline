package com.lol.telemetry.stream.job;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import com.lol.telemetry.stream.model.GoldDiffEvent;
import com.lol.telemetry.stream.model.KillEvent;
import com.lol.telemetry.stream.model.RawMatchEvent;
import com.lol.telemetry.stream.sink.ClickHouseSink;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.serialization.AbstractDeserializationSchema;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.io.Serializable;
import java.time.Duration;

/**
 * Flink job that builds a running {@code match_summary} record for each match.
 *
 * Data sources:
 *   gold-updates  → gold totals, max gold diff, game duration
 *   kill-events   → kill counts, first blood
 *   match-events  → GAME_END (winner), BUILDING_KILL (towers),
 *                   ELITE_MONSTER_KILL (dragons/barons), CHAMPION_SPECIAL_KILL (first blood)
 *
 * The summary is updated periodically via a processing-time timer (every EMIT_INTERVAL_MS).
 * Each emit is an upsert into ClickHouse's ReplacingMergeTree table.
 */
public class MatchSummaryJob {

    private static final Logger LOG = LoggerFactory.getLogger(MatchSummaryJob.class);
    private static final long EMIT_INTERVAL_MS = 30_000L;

    // ─── Build ────────────────────────────────────────────────────────────────

    public static void build(StreamExecutionEnvironment env,
                              String kafkaBootstrap,
                              String clickhouseUrl,
                              String clickhouseUser,
                              String clickhousePassword) {

        LOG.info("Building MatchSummaryJob...");

        // ── Gold stream ──
        KafkaSource<GoldDiffEvent> goldSource = KafkaSource.<GoldDiffEvent>builder()
                .setBootstrapServers(kafkaBootstrap)
                .setTopics("gold-updates")
                .setGroupId("flink-match-summary-gold-consumer")
                .setStartingOffsets(OffsetsInitializer.earliest())
                .setValueOnlyDeserializer(new GoldDeserializer())
                .build();

        DataStream<SummaryEvent> goldEvents = env
                .fromSource(goldSource,
                        WatermarkStrategy.<GoldDiffEvent>forBoundedOutOfOrderness(Duration.ofSeconds(5))
                                .withTimestampAssigner((e, ts) -> e.getGameTimestamp()),
                        "Match Summary - Gold Source")
                .name("summary-gold-source")
                .map(SummaryEvent::fromGold)
                .returns(TypeInformation.of(SummaryEvent.class))
                .name("summary-gold-mapper");

        // ── Kill stream ──
        KafkaSource<KillEvent> killSource = KafkaSource.<KillEvent>builder()
                .setBootstrapServers(kafkaBootstrap)
                .setTopics("kill-events")
                .setGroupId("flink-match-summary-kill-consumer")
                .setStartingOffsets(OffsetsInitializer.earliest())
                .setValueOnlyDeserializer(new KillDeserializer())
                .build();

        DataStream<SummaryEvent> killEvents = env
                .fromSource(killSource,
                        WatermarkStrategy.<KillEvent>forBoundedOutOfOrderness(Duration.ofSeconds(5))
                                .withTimestampAssigner((e, ts) -> e.getGameTimestamp()),
                        "Match Summary - Kill Source")
                .name("summary-kill-source")
                .map(SummaryEvent::fromKill)
                .returns(TypeInformation.of(SummaryEvent.class))
                .name("summary-kill-mapper");

        // ── Match events stream (GAME_END, BUILDING_KILL, ELITE_MONSTER_KILL) ──
        KafkaSource<RawMatchEvent> matchEventSource = KafkaSource.<RawMatchEvent>builder()
                .setBootstrapServers(kafkaBootstrap)
                .setTopics("match-events")
                .setGroupId("flink-match-summary-events-consumer")
                .setStartingOffsets(OffsetsInitializer.earliest())
                .setValueOnlyDeserializer(new RawMatchEventDeserializer())
                .build();

        DataStream<SummaryEvent> matchEvents = env
                .fromSource(matchEventSource,
                        WatermarkStrategy.<RawMatchEvent>forBoundedOutOfOrderness(Duration.ofSeconds(5))
                                .withTimestampAssigner((e, ts) -> e.getGameTimestamp()),
                        "Match Summary - Match Events Source")
                .name("summary-match-events-source")
                .filter(e -> {
                    String t = e.getEventType();
                    return "GAME_END".equals(t)
                            || "BUILDING_KILL".equals(t)
                            || "ELITE_MONSTER_KILL".equals(t)
                            || "CHAMPION_SPECIAL_KILL".equals(t);
                })
                .name("summary-match-events-filter")
                .map(SummaryEvent::fromMatchEvent)
                .returns(TypeInformation.of(SummaryEvent.class))
                .name("summary-match-events-mapper");

        // ── Union all three streams → key by matchId → stateful processor ──
        DataStream<MatchSummaryRecord> summaryStream = goldEvents
                .union(killEvents)
                .union(matchEvents)
                .keyBy(e -> e.matchId)
                .process(new MatchSummaryProcessor(EMIT_INTERVAL_MS))
                .name("match-summary-stateful");

        String insertSql = "INSERT INTO lol_telemetry.match_summary " +
                "(match_id, match_date, tournament, blue_team, red_team, winner, " +
                "game_duration_sec, total_kills, blue_gold_total, red_gold_total, " +
                "max_gold_diff, first_blood_team, first_tower_team, " +
                "blue_dragons, red_dragons, blue_barons, red_barons, " +
                "blue_towers, red_towers) " +
                "VALUES (?, today(), ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)";

        summaryStream.addSink(new ClickHouseSink<>(
                clickhouseUrl, clickhouseUser, clickhousePassword,
                insertSql,
                (ps, r) -> {
                    ps.setString(1, r.matchId);
                    ps.setString(2, r.tournament);
                    ps.setString(3, r.blueTeam);
                    ps.setString(4, r.redTeam);
                    ps.setString(5, r.winner);
                    ps.setInt(6, r.gameDurationSec);
                    ps.setInt(7, r.totalKills);
                    ps.setLong(8, r.blueGoldTotal);
                    ps.setLong(9, r.redGoldTotal);
                    ps.setLong(10, r.maxGoldDiff);
                    ps.setString(11, r.firstBloodTeam);
                    ps.setString(12, r.firstTowerTeam);
                    ps.setInt(13, r.blueDragons);
                    ps.setInt(14, r.redDragons);
                    ps.setInt(15, r.blueBarons);
                    ps.setInt(16, r.redBarons);
                    ps.setInt(17, r.blueTowers);
                    ps.setInt(18, r.redTowers);
                }
        )).name("clickhouse-match-summary-sink");

        LOG.info("MatchSummaryJob configured successfully");
    }

    // ─── Unified event envelope ────────────────────────────────────────────────

    public enum EventType { GOLD, KILL, MATCH_EVENT }

    public static class SummaryEvent implements Serializable {
        public EventType type;
        public String    matchId;
        public long      gameTimestamp;

        // Gold
        public long blueGold;
        public long redGold;
        public long goldDiff;

        // Kill
        public String killerTeam;

        // Match event
        public String matchEventType;
        // GAME_END
        public Integer winningTeam;
        // BUILDING_KILL
        public String buildingType;
        public String killerTeamLabel;  // "BLUE" or "RED" derived from killerTeamId/killerId
        // ELITE_MONSTER_KILL
        public String monsterType;
        // CHAMPION_SPECIAL_KILL
        public String killType;

        public static SummaryEvent fromGold(GoldDiffEvent e) {
            SummaryEvent se = new SummaryEvent();
            se.type          = EventType.GOLD;
            se.matchId       = e.getMatchId();
            se.gameTimestamp = e.getGameTimestamp();
            se.blueGold      = e.getTeamBlueGold();
            se.redGold       = e.getTeamRedGold();
            se.goldDiff      = e.getGoldDiff();
            return se;
        }

        public static SummaryEvent fromKill(KillEvent e) {
            SummaryEvent se = new SummaryEvent();
            se.type          = EventType.KILL;
            se.matchId       = e.getMatchId();
            se.gameTimestamp = e.getGameTimestamp();
            se.killerTeam    = e.getKillerTeam();
            return se;
        }

        public static SummaryEvent fromMatchEvent(RawMatchEvent e) {
            SummaryEvent se = new SummaryEvent();
            se.type           = EventType.MATCH_EVENT;
            se.matchId        = e.getMatchId();
            se.gameTimestamp  = e.getGameTimestamp();
            se.matchEventType = e.getEventType();
            se.winningTeam    = e.getWinningTeam();
            se.buildingType   = e.getBuildingType();
            se.monsterType    = e.getMonsterType();
            se.killType       = e.getKillType();
            se.killerTeamLabel = e.getKillerTeamLabel();
            return se;
        }
    }

    // ─── Stateful processor ───────────────────────────────────────────────────

    public static class MatchSummaryProcessor
            extends KeyedProcessFunction<String, SummaryEvent, MatchSummaryRecord> {

        private final long emitIntervalMs;

        // Gold state
        private transient ValueState<Long>    blueGoldState;
        private transient ValueState<Long>    redGoldState;
        private transient ValueState<Long>    maxGoldDiffState;
        private transient ValueState<Long>    latestGoldTsState;

        // Kill state
        private transient ValueState<Integer> blueKillsState;
        private transient ValueState<Integer> redKillsState;
        private transient ValueState<String>  firstBloodTeamState;

        // Building / objective state (from match-events)
        private transient ValueState<Integer> blueTowersState;
        private transient ValueState<Integer> redTowersState;
        private transient ValueState<Integer> blueDragonsState;
        private transient ValueState<Integer> redDragonsState;
        private transient ValueState<Integer> blueBaronsState;
        private transient ValueState<Integer> redBaronsState;
        private transient ValueState<String>  firstTowerTeamState;
        private transient ValueState<String>  winnerState;

        // Timer
        private transient ValueState<Long>    nextTimerState;
        private transient ValueState<String>  matchIdState;

        public MatchSummaryProcessor(long emitIntervalMs) {
            this.emitIntervalMs = emitIntervalMs;
        }

        @Override
        public void open(Configuration parameters) {
            blueGoldState       = vs("blueGold",       Long.class);
            redGoldState        = vs("redGold",        Long.class);
            maxGoldDiffState    = vs("maxGoldDiff",    Long.class);
            latestGoldTsState   = vs("latestGoldTs",   Long.class);
            blueKillsState      = vs("blueKills",      Integer.class);
            redKillsState       = vs("redKills",       Integer.class);
            firstBloodTeamState = vs("firstBlood",     String.class);
            blueTowersState     = vs("blueTowers",     Integer.class);
            redTowersState      = vs("redTowers",      Integer.class);
            blueDragonsState    = vs("blueDragons",    Integer.class);
            redDragonsState     = vs("redDragons",     Integer.class);
            blueBaronsState     = vs("blueBarons",     Integer.class);
            redBaronsState      = vs("redBarons",      Integer.class);
            firstTowerTeamState = vs("firstTower",     String.class);
            winnerState         = vs("winner",         String.class);
            nextTimerState      = vs("nextTimer",      Long.class);
            matchIdState        = vs("matchId",        String.class);
        }

        @Override
        public void processElement(SummaryEvent event, Context ctx, Collector<MatchSummaryRecord> out)
                throws Exception {

            if (matchIdState.value() == null) matchIdState.update(event.matchId);

            switch (event.type) {
                case GOLD -> processGold(event);
                case KILL -> processKill(event);
                case MATCH_EVENT -> processMatchEvent(event);
            }

            // Register periodic timer once per match
            if (nextTimerState.value() == null) {
                long fireAt = ctx.timerService().currentProcessingTime() + emitIntervalMs;
                ctx.timerService().registerProcessingTimeTimer(fireAt);
                nextTimerState.update(fireAt);
            }
        }

        private void processGold(SummaryEvent e) throws Exception {
            blueGoldState.update(e.blueGold);
            redGoldState.update(e.redGold);
            long absGoldDiff = Math.abs(e.goldDiff);
            if (maxGoldDiffState.value() == null || absGoldDiff > maxGoldDiffState.value()) {
                maxGoldDiffState.update(absGoldDiff);
            }
            if (latestGoldTsState.value() == null || e.gameTimestamp > latestGoldTsState.value()) {
                latestGoldTsState.update(e.gameTimestamp);
            }
        }

        private void processKill(SummaryEvent e) throws Exception {
            if ("BLUE".equals(e.killerTeam)) {
                blueKillsState.update(blueKillsState.value() == null ? 1 : blueKillsState.value() + 1);
            } else {
                redKillsState.update(redKillsState.value() == null ? 1 : redKillsState.value() + 1);
            }
            if (firstBloodTeamState.value() == null && e.killerTeam != null) {
                firstBloodTeamState.update(e.killerTeam);
            }
        }

        private void processMatchEvent(SummaryEvent e) throws Exception {
            if (e.matchEventType == null) return;

            switch (e.matchEventType) {
                case "GAME_END" -> {
                    if (e.winningTeam != null) {
                        winnerState.update(e.winningTeam == 100 ? "BLUE" : "RED");
                        LOG.info("GAME_END received for match={}: winner={}",
                                matchIdState.value(), winnerState.value());
                    }
                }
                case "BUILDING_KILL" -> {
                    if ("TOWER_BUILDING".equals(e.buildingType)) {
                        // Tower was killed by the opposing team
                        // killerTeamLabel = team that KILLED the tower
                        if ("BLUE".equals(e.killerTeamLabel)) {
                            blueTowersState.update(orZeroI(blueTowersState.value()) + 1);
                        } else if ("RED".equals(e.killerTeamLabel)) {
                            redTowersState.update(orZeroI(redTowersState.value()) + 1);
                        }
                        // Track first tower
                        if (firstTowerTeamState.value() == null && e.killerTeamLabel != null) {
                            firstTowerTeamState.update(e.killerTeamLabel);
                        }
                    }
                }
                case "ELITE_MONSTER_KILL" -> {
                    if (e.monsterType == null) return;
                    if (e.monsterType.contains("DRAGON")) {
                        if ("BLUE".equals(e.killerTeamLabel)) {
                            blueDragonsState.update(orZeroI(blueDragonsState.value()) + 1);
                        } else {
                            redDragonsState.update(orZeroI(redDragonsState.value()) + 1);
                        }
                    } else if ("BARON_NASHOR".equals(e.monsterType)) {
                        if ("BLUE".equals(e.killerTeamLabel)) {
                            blueBaronsState.update(orZeroI(blueBaronsState.value()) + 1);
                        } else {
                            redBaronsState.update(orZeroI(redBaronsState.value()) + 1);
                        }
                    }
                }
                case "CHAMPION_SPECIAL_KILL" -> {
                    // Override first blood with the accurate CHAMPION_SPECIAL_KILL event
                    if ("KILL_FIRST_BLOOD".equals(e.killType) && e.killerTeamLabel != null) {
                        firstBloodTeamState.update(e.killerTeamLabel);
                    }
                }
            }
        }

        @Override
        public void onTimer(long timestamp, OnTimerContext ctx, Collector<MatchSummaryRecord> out)
                throws Exception {
            MatchSummaryRecord rec = buildRecord();
            if (rec != null) {
                out.collect(rec);
                LOG.debug("MatchSummary emitted for match={}", matchIdState.value());
            }
            // Re-arm timer
            long fireAt = ctx.timerService().currentProcessingTime() + emitIntervalMs;
            ctx.timerService().registerProcessingTimeTimer(fireAt);
            nextTimerState.update(fireAt);
        }

        private MatchSummaryRecord buildRecord() throws Exception {
            Long latestGoldTs = latestGoldTsState.value();
            if (latestGoldTs == null) return null;

            long blueGold    = orZero(blueGoldState.value());
            long redGold     = orZero(redGoldState.value());
            long maxDiff     = orZero(maxGoldDiffState.value());
            int  blueKills   = orZeroI(blueKillsState.value());
            int  redKills    = orZeroI(redKillsState.value());
            int  durationSec = (int)(latestGoldTs / 1000);

            // Winner: prefer GAME_END result, fallback to gold advantage
            String winner = winnerState.value() != null
                    ? winnerState.value()
                    : (blueGold > redGold ? "BLUE" : "RED");

            MatchSummaryRecord r = new MatchSummaryRecord();
            r.matchId        = orStr(matchIdState.value(), "unknown");
            r.tournament     = "LCK";
            r.blueTeam       = "Blue Side";
            r.redTeam        = "Red Side";
            r.winner         = winner;
            r.gameDurationSec = durationSec;
            r.totalKills     = blueKills + redKills;
            r.blueGoldTotal  = blueGold;
            r.redGoldTotal   = redGold;
            r.maxGoldDiff    = maxDiff;
            r.firstBloodTeam = orStr(firstBloodTeamState.value(), "UNKNOWN");
            r.firstTowerTeam = orStr(firstTowerTeamState.value(), "UNKNOWN");
            r.blueDragons    = orZeroI(blueDragonsState.value());
            r.redDragons     = orZeroI(redDragonsState.value());
            r.blueBarons     = orZeroI(blueBaronsState.value());
            r.redBarons      = orZeroI(redBaronsState.value());
            r.blueTowers     = orZeroI(blueTowersState.value());
            r.redTowers      = orZeroI(redTowersState.value());
            return r;
        }

        @SuppressWarnings("unchecked")
        private <T> ValueState<T> vs(String name, Class<T> clazz) {
            return getRuntimeContext().getState(new ValueStateDescriptor<>(name, TypeInformation.of(clazz)));
        }

        private long   orZero(Long v)    { return v == null ? 0L : v; }
        private int    orZeroI(Integer v){ return v == null ? 0  : v; }
        private String orStr(String v, String def) { return v != null ? v : def; }
    }

    // ─── Result POJO ──────────────────────────────────────────────────────────

    public static class MatchSummaryRecord implements Serializable {
        public String matchId;
        public String tournament;
        public String blueTeam;
        public String redTeam;
        public String winner;
        public int    gameDurationSec;
        public int    totalKills;
        public long   blueGoldTotal;
        public long   redGoldTotal;
        public long   maxGoldDiff;
        public String firstBloodTeam;
        public String firstTowerTeam;
        public int    blueDragons;
        public int    redDragons;
        public int    blueBarons;
        public int    redBarons;
        public int    blueTowers;
        public int    redTowers;
    }

    // ─── Deserializers ────────────────────────────────────────────────────────

    private static class GoldDeserializer extends AbstractDeserializationSchema<GoldDiffEvent> {
        private transient ObjectMapper mapper;
        @Override
        public GoldDiffEvent deserialize(byte[] message) throws IOException {
            if (mapper == null) { mapper = new ObjectMapper(); mapper.registerModule(new JavaTimeModule()); }
            return mapper.readValue(message, GoldDiffEvent.class);
        }
    }

    private static class KillDeserializer extends AbstractDeserializationSchema<KillEvent> {
        private transient ObjectMapper mapper;
        @Override
        public KillEvent deserialize(byte[] message) throws IOException {
            if (mapper == null) { mapper = new ObjectMapper(); mapper.registerModule(new JavaTimeModule()); }
            return mapper.readValue(message, KillEvent.class);
        }
    }

    private static class RawMatchEventDeserializer extends AbstractDeserializationSchema<RawMatchEvent> {
        private transient ObjectMapper mapper;
        @Override
        public RawMatchEvent deserialize(byte[] message) throws IOException {
            if (mapper == null) { mapper = new ObjectMapper(); mapper.registerModule(new JavaTimeModule()); }
            return mapper.readValue(message, RawMatchEvent.class);
        }
    }
}
