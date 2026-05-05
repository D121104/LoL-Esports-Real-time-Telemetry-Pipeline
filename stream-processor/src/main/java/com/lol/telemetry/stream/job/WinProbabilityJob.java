package com.lol.telemetry.stream.job;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import com.lol.telemetry.stream.model.GoldDiffEvent;
import com.lol.telemetry.stream.model.RawMatchEvent;
import com.lol.telemetry.stream.model.WinProbabilityResult;
import com.lol.telemetry.stream.sink.ClickHouseSink;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.serialization.AbstractDeserializationSchema;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.common.typeinfo.Types;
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
import java.sql.Timestamp;
import java.time.Duration;

/**
 * Flink job that predicts win probability in real-time using logistic regression.
 *
 * Features used:
 *   - goldDiffPct   (from gold-updates)
 *   - gameDurationMin (from gold-updates)
 *   - killDiff      (blueKills - redKills, from match-events: CHAMPION_KILL)
 *   - towerDiff     (blueTowers - redTowers, from match-events: BUILDING_KILL)
 *   - dragonDiff    (blueDragons - redDragons, from match-events: ELITE_MONSTER_KILL DRAGON)
 *   - baronDiff     (blueBarons - redBarons, from match-events: ELITE_MONSTER_KILL BARON_NASHOR)
 *
 * Model: sigmoid(z) = 1 / (1 + e^(-z))
 *   z = w0 + w1*goldPct + w2*gameDurationMin + w3*killDiff + w4*towerDiff
 *         + w5*dragonDiff + w6*baronDiff
 */
public class WinProbabilityJob {

    private static final Logger LOG = LoggerFactory.getLogger(WinProbabilityJob.class);

    // Logistic regression weights
    private static final double W0_INTERCEPT   = 0.0;
    private static final double W1_GOLD        = 0.15;
    private static final double W2_GAME_TIME   = -0.02;
    private static final double W3_KILL        = 0.08;
    private static final double W4_TOWER       = 0.12;
    private static final double W5_DRAGON      = 0.10;
    private static final double W6_BARON       = 0.18;
    private static final String MODEL_VERSION  = "v2.0-logistic-multi-feature";

    // ─── Build ────────────────────────────────────────────────────────────────

    public static void build(StreamExecutionEnvironment env,
            String kafkaBootstrap,
            String clickhouseUrl,
            String clickhouseUser,
            String clickhousePassword) {

        LOG.info("Building WinProbabilityJob (model: {})...", MODEL_VERSION);

        // ── Gold stream ──
        KafkaSource<GoldDiffEvent> goldSource = KafkaSource.<GoldDiffEvent>builder()
                .setBootstrapServers(kafkaBootstrap)
                .setTopics("gold-updates")
                .setGroupId("flink-win-probability-gold-consumer")
                .setStartingOffsets(OffsetsInitializer.earliest())
                .setValueOnlyDeserializer(new GoldDiffDeserializer())
                .build();

        DataStream<WinProbInput> goldStream = env
                .fromSource(goldSource,
                        WatermarkStrategy.<GoldDiffEvent>forBoundedOutOfOrderness(Duration.ofSeconds(5))
                                .withTimestampAssigner((e, ts) -> e.getGameTimestamp()),
                        "Win Probability - Gold Source")
                .name("win-prob-gold-source")
                .map(WinProbInput::fromGold)
                .returns(TypeInformation.of(WinProbInput.class))
                .name("win-prob-gold-mapper");

        // ── Match events stream (BUILDING_KILL, ELITE_MONSTER_KILL, CHAMPION_KILL) ──
        KafkaSource<RawMatchEvent> matchEventSource = KafkaSource.<RawMatchEvent>builder()
                .setBootstrapServers(kafkaBootstrap)
                .setTopics("match-events")
                .setGroupId("flink-win-probability-events-consumer")
                .setStartingOffsets(OffsetsInitializer.earliest())
                .setValueOnlyDeserializer(new RawMatchEventDeserializer())
                .build();

        DataStream<WinProbInput> matchEventStream = env
                .fromSource(matchEventSource,
                        WatermarkStrategy.<RawMatchEvent>forBoundedOutOfOrderness(Duration.ofSeconds(5))
                                .withTimestampAssigner((e, ts) -> e.getGameTimestamp()),
                        "Win Probability - Match Events Source")
                .name("win-prob-events-source")
                .filter(e -> {
                    String t = e.getEventType();
                    return "BUILDING_KILL".equals(t)
                            || "ELITE_MONSTER_KILL".equals(t)
                            || "CHAMPION_KILL".equals(t);
                })
                .name("win-prob-events-filter")
                .map(WinProbInput::fromMatchEvent)
                .returns(TypeInformation.of(WinProbInput.class))
                .name("win-prob-events-mapper");

        // ── Union → key by matchId → stateful processor ──
        DataStream<WinProbabilityResult> probabilityStream = goldStream
                .union(matchEventStream)
                .keyBy(e -> e.matchId)
                .process(new WinProbabilityProcessor())
                .name("win-probability-stateful");

        // ── Sink to ClickHouse ──
        String insertSql = "INSERT INTO lol_telemetry.match_win_probability " +
                "(match_id, game_timestamp, blue_win_probability, red_win_probability, " +
                "gold_diff_feature, kill_diff_feature, tower_diff_feature, dragon_diff_feature, " +
                "baron_diff_feature, game_duration_min, model_version, event_time) " +
                "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, now64(3))";

        probabilityStream.addSink(new ClickHouseSink<>(
                clickhouseUrl, clickhouseUser, clickhousePassword,
                insertSql,
                (ps, result) -> {
                    ps.setString(1, result.getMatchId());
                    ps.setTimestamp(2, new Timestamp(result.getGameTimestamp()));
                    ps.setDouble(3, result.getBlueWinProbability());
                    ps.setDouble(4, result.getRedWinProbability());
                    ps.setDouble(5, result.getGoldDiffFeature());
                    ps.setDouble(6, result.getKillDiffFeature());
                    ps.setDouble(7, result.getTowerDiffFeature());
                    ps.setDouble(8, result.getDragonDiffFeature());
                    ps.setDouble(9, result.getBaronDiffFeature());
                    ps.setDouble(10, result.getGameDurationMin());
                    ps.setString(11, result.getModelVersion());
                })).name("clickhouse-win-probability-sink");

        LOG.info("WinProbabilityJob configured successfully");
    }

    // ─── Input envelope ───────────────────────────────────────────────────────

    public static class WinProbInput implements Serializable {
        public enum SourceType { GOLD, MATCH_EVENT }

        public SourceType sourceType;
        public String     matchId;
        public long       gameTimestamp;

        // From GOLD
        public double goldDiffPct;
        public double gameDurationMin;

        // From MATCH_EVENT
        public String  matchEventType;
        public String  monsterType;
        public String  killerTeamLabel;
        public String  buildingType;

        public static WinProbInput fromGold(GoldDiffEvent e) {
            WinProbInput i = new WinProbInput();
            i.sourceType      = SourceType.GOLD;
            i.matchId         = e.getMatchId();
            i.gameTimestamp   = e.getGameTimestamp();
            i.goldDiffPct     = e.getGoldDiffPercentage();
            i.gameDurationMin = e.getGameTimestamp() / 60000.0;
            return i;
        }

        public static WinProbInput fromMatchEvent(RawMatchEvent e) {
            WinProbInput i = new WinProbInput();
            i.sourceType      = SourceType.MATCH_EVENT;
            i.matchId         = e.getMatchId();
            i.gameTimestamp   = e.getGameTimestamp();
            i.matchEventType  = e.getEventType();
            i.monsterType     = e.getMonsterType();
            i.killerTeamLabel = e.getKillerTeamLabel();
            i.buildingType    = e.getBuildingType();
            return i;
        }
    }

    // ─── Stateful processor ───────────────────────────────────────────────────

    public static class WinProbabilityProcessor
            extends KeyedProcessFunction<String, WinProbInput, WinProbabilityResult> {

        private transient ValueState<Double>  latestGoldDiffPctState;
        private transient ValueState<Double>  latestGameDurationState;
        private transient ValueState<Integer> blueKillsState;
        private transient ValueState<Integer> redKillsState;
        private transient ValueState<Integer> blueTowersState;
        private transient ValueState<Integer> redTowersState;
        private transient ValueState<Integer> blueDragonsState;
        private transient ValueState<Integer> redDragonsState;
        private transient ValueState<Integer> blueBaronsState;
        private transient ValueState<Integer> redBaronsState;
        private transient ValueState<String>  matchIdState;

        @Override
        public void open(Configuration parameters) {
            latestGoldDiffPctState  = getRuntimeContext().getState(new ValueStateDescriptor<>("goldDiffPct", Types.DOUBLE));
            latestGameDurationState = getRuntimeContext().getState(new ValueStateDescriptor<>("gameDuration", Types.DOUBLE));
            blueKillsState          = getRuntimeContext().getState(new ValueStateDescriptor<>("blueKills",   Types.INT));
            redKillsState           = getRuntimeContext().getState(new ValueStateDescriptor<>("redKills",    Types.INT));
            blueTowersState         = getRuntimeContext().getState(new ValueStateDescriptor<>("blueTowers",  Types.INT));
            redTowersState          = getRuntimeContext().getState(new ValueStateDescriptor<>("redTowers",   Types.INT));
            blueDragonsState        = getRuntimeContext().getState(new ValueStateDescriptor<>("blueDragons", Types.INT));
            redDragonsState         = getRuntimeContext().getState(new ValueStateDescriptor<>("redDragons",  Types.INT));
            blueBaronsState         = getRuntimeContext().getState(new ValueStateDescriptor<>("blueBarons",  Types.INT));
            redBaronsState          = getRuntimeContext().getState(new ValueStateDescriptor<>("redBarons",   Types.INT));
            matchIdState            = getRuntimeContext().getState(new ValueStateDescriptor<>("matchId",     Types.STRING));
        }

        @Override
        public void processElement(WinProbInput input, Context ctx, Collector<WinProbabilityResult> out)
                throws Exception {

            if (matchIdState.value() == null) matchIdState.update(input.matchId);

            if (input.sourceType == WinProbInput.SourceType.GOLD) {
                latestGoldDiffPctState.update(input.goldDiffPct);
                latestGameDurationState.update(input.gameDurationMin);

                // Emit a new win probability prediction on every gold update
                WinProbabilityResult result = computeProbability(input.matchId, input.gameTimestamp);
                out.collect(result);

            } else {
                // Update feature accumulators from match events
                accumulate(input);
                // No emit — will be emitted on next gold update
            }
        }

        private void accumulate(WinProbInput input) throws Exception {
            if (input.matchEventType == null) return;

            switch (input.matchEventType) {
                case "CHAMPION_KILL" -> {
                    if ("BLUE".equals(input.killerTeamLabel)) {
                        blueKillsState.update(orZeroI(blueKillsState.value()) + 1);
                    } else if ("RED".equals(input.killerTeamLabel)) {
                        redKillsState.update(orZeroI(redKillsState.value()) + 1);
                    }
                }
                case "BUILDING_KILL" -> {
                    if ("TOWER_BUILDING".equals(input.buildingType)) {
                        if ("BLUE".equals(input.killerTeamLabel)) {
                            blueTowersState.update(orZeroI(blueTowersState.value()) + 1);
                        } else if ("RED".equals(input.killerTeamLabel)) {
                            redTowersState.update(orZeroI(redTowersState.value()) + 1);
                        }
                    }
                }
                case "ELITE_MONSTER_KILL" -> {
                    if (input.monsterType == null) return;
                    if (input.monsterType.contains("DRAGON")) {
                        if ("BLUE".equals(input.killerTeamLabel)) {
                            blueDragonsState.update(orZeroI(blueDragonsState.value()) + 1);
                        } else {
                            redDragonsState.update(orZeroI(redDragonsState.value()) + 1);
                        }
                    } else if ("BARON_NASHOR".equals(input.monsterType)) {
                        if ("BLUE".equals(input.killerTeamLabel)) {
                            blueBaronsState.update(orZeroI(blueBaronsState.value()) + 1);
                        } else {
                            redBaronsState.update(orZeroI(redBaronsState.value()) + 1);
                        }
                    }
                }
            }
        }

        private WinProbabilityResult computeProbability(String matchId, long gameTimestamp) throws Exception {
            double goldDiffPct    = orZeroD(latestGoldDiffPctState.value());
            double gameDurationMin = orZeroD(latestGameDurationState.value());

            int blueKills   = orZeroI(blueKillsState.value());
            int redKills    = orZeroI(redKillsState.value());
            int blueTowers  = orZeroI(blueTowersState.value());
            int redTowers   = orZeroI(redTowersState.value());
            int blueDragons = orZeroI(blueDragonsState.value());
            int redDragons  = orZeroI(redDragonsState.value());
            int blueBarons  = orZeroI(blueBaronsState.value());
            int redBarons   = orZeroI(redBaronsState.value());

            double killDiff   = blueKills   - redKills;
            double towerDiff  = blueTowers  - redTowers;
            double dragonDiff = blueDragons - redDragons;
            double baronDiff  = blueBarons  - redBarons;

            // Logistic regression: z = w0 + sum(wi * xi)
            double z = W0_INTERCEPT
                    + W1_GOLD      * goldDiffPct
                    + W2_GAME_TIME * gameDurationMin
                    + W3_KILL      * killDiff
                    + W4_TOWER     * towerDiff
                    + W5_DRAGON    * dragonDiff
                    + W6_BARON     * baronDiff;

            // Late-game amplifier
            if (gameDurationMin > 20) z *= 1.2;

            double blueWinProb = 1.0 / (1.0 + Math.exp(-z));
            blueWinProb = Math.max(0.01, Math.min(0.99, blueWinProb));
            double redWinProb = 1.0 - blueWinProb;

            LOG.debug("WinProb: match={}, z={:.3f}, blue={:.2f}%, features=[gold={:.1f}, kill={}, tower={}, dragon={}, baron={}]",
                    matchId, z, blueWinProb * 100, goldDiffPct, killDiff, towerDiff, dragonDiff, baronDiff);

            return WinProbabilityResult.builder()
                    .matchId(matchId)
                    .gameTimestamp(gameTimestamp)
                    .blueWinProbability(blueWinProb)
                    .redWinProbability(redWinProb)
                    .goldDiffFeature(goldDiffPct)
                    .killDiffFeature(killDiff)
                    .towerDiffFeature(towerDiff)
                    .dragonDiffFeature(dragonDiff)
                    .baronDiffFeature(baronDiff)
                    .gameDurationMin(gameDurationMin)
                    .modelVersion(MODEL_VERSION)
                    .build();
        }

        private int    orZeroI(Integer v) { return v == null ? 0  : v; }
        private double orZeroD(Double  v) { return v == null ? 0.0 : v; }
    }

    // ─── Deserializers ────────────────────────────────────────────────────────

    private static class GoldDiffDeserializer extends AbstractDeserializationSchema<GoldDiffEvent> {
        private transient ObjectMapper mapper;
        @Override
        public GoldDiffEvent deserialize(byte[] message) throws IOException {
            if (mapper == null) { mapper = new ObjectMapper(); mapper.registerModule(new JavaTimeModule()); }
            return mapper.readValue(message, GoldDiffEvent.class);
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
