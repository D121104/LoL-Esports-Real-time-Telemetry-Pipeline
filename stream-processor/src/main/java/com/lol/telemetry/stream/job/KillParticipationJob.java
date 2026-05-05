package com.lol.telemetry.stream.job;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import com.lol.telemetry.stream.model.KillEvent;
import com.lol.telemetry.stream.sink.ClickHouseSink;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.serialization.AbstractDeserializationSchema;
import org.apache.flink.api.common.state.MapState;
import org.apache.flink.api.common.state.MapStateDescriptor;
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
import java.time.Duration;
import java.util.HashMap;
import java.util.Map;

/**
 * Flink job that computes Kill Participation % per player per match.
 *
 * <p><b>Fix</b>: replaced {@code TumblingEventTimeWindows} (which stalls when the
 * watermark never advances past the window boundary for bounded event streams)
 * with a stateful {@link KeyedProcessFunction} that fires on a processing-time
 * timer every {@code EMIT_INTERVAL_MS}. This guarantees results are written to
 * ClickHouse regardless of whether new events arrive.
 *
 * <p>Kill Participation = (Kills + Assists) / Team Total Kills * 100
 */
public class KillParticipationJob {

    private static final Logger LOG = LoggerFactory.getLogger(KillParticipationJob.class);

    /** How often to flush per-match stats to ClickHouse (processing time). */
    private static final long EMIT_INTERVAL_MS = 30_000L;

    public static void build(StreamExecutionEnvironment env,
                              String kafkaBootstrap,
                              String clickhouseUrl,
                              String clickhouseUser,
                              String clickhousePassword) {

        LOG.info("Building KillParticipationJob (stateful timer-based)...");

        KafkaSource<KillEvent> source = KafkaSource.<KillEvent>builder()
                .setBootstrapServers(kafkaBootstrap)
                .setTopics("kill-events")
                .setGroupId("flink-kill-participation-consumer")
                .setStartingOffsets(OffsetsInitializer.earliest())
                .setValueOnlyDeserializer(new KillEventDeserializer())
                .build();

        WatermarkStrategy<KillEvent> watermarkStrategy = WatermarkStrategy
                .<KillEvent>forBoundedOutOfOrderness(Duration.ofSeconds(5))
                .withTimestampAssigner((event, ts) -> event.getGameTimestamp());

        DataStream<KillEvent> killStream = env
                .fromSource(source, watermarkStrategy, "Kill Events Kafka Source")
                .name("kill-events-source");

        // INSERT SQL: one row per participant (10 rows per emit per match)
        String insertSql = "INSERT INTO lol_telemetry.kill_participation " +
                "(match_id, window_start, window_end, participant_id, player_name, team, " +
                "kills, deaths, assists, kill_participation, kda_ratio, event_time) " +
                "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, now64(3))";

        // Key by matchId — one accumulator per active match
        DataStream<KillParticipationResult> kpStream = killStream
                .keyBy(KillEvent::getMatchId)
                .process(new KillParticipationProcessor(EMIT_INTERVAL_MS))
                .name("kill-participation-stateful");

        // FlatMap: expand one KillParticipationResult → 10 rows (one per player)
        DataStream<KillParticipationRow> rowStream = kpStream
                .flatMap((KillParticipationResult result, Collector<KillParticipationRow> out) -> {
                    for (int pid = 1; pid <= 10; pid++) {
                        int kills   = result.kills.getOrDefault(pid, 0);
                        int deaths  = result.deaths.getOrDefault(pid, 0);
                        int assists = result.assists.getOrDefault(pid, 0);
                        int teamKills = pid <= 5 ? result.blueKills : result.redKills;
                        double kp  = teamKills > 0 ? (double)(kills + assists) / teamKills * 100.0 : 0.0;
                        double kda = deaths > 0 ? (double)(kills + assists) / deaths
                                                : (double)(kills + assists);
                        out.collect(new KillParticipationRow(
                                result.matchId, result.windowStart, result.windowEnd,
                                pid, kills, deaths, assists, kp, kda));
                    }
                })
                .returns(TypeInformation.of(KillParticipationRow.class))
                .name("kill-participation-expand");

        rowStream.addSink(new ClickHouseSink<>(
                clickhouseUrl, clickhouseUser, clickhousePassword,
                insertSql,
                (ps, row) -> {
                    ps.setString(1, row.matchId);
                    ps.setLong(2, row.windowStart);
                    ps.setLong(3, row.windowEnd);
                    ps.setInt(4, row.participantId);
                    ps.setString(5, "Player-" + row.participantId);
                    ps.setString(6, row.participantId <= 5 ? "BLUE" : "RED");
                    ps.setInt(7, row.kills);
                    ps.setInt(8, row.deaths);
                    ps.setInt(9, row.assists);
                    ps.setDouble(10, row.killParticipation);
                    ps.setDouble(11, row.kdaRatio);
                }
        )).name("clickhouse-kill-participation-sink");

        LOG.info("KillParticipationJob configured successfully");
    }

    // =========================================================================
    // Stateful Processor
    // =========================================================================

    /**
     * Accumulates per-player kill/death/assist totals using Flink keyed state,
     * then emits a snapshot on a repeating processing-time timer.
     */
    public static class KillParticipationProcessor
            extends KeyedProcessFunction<String, KillEvent, KillParticipationResult> {

        private final long emitIntervalMs;

        private transient MapState<String, Integer> killsState;
        private transient MapState<String, Integer> deathsState;
        private transient MapState<String, Integer> assistsState;
        private transient ValueState<Integer> blueKillsState;
        private transient ValueState<Integer> redKillsState;
        private transient ValueState<Long>    windowStartState;
        private transient ValueState<Long>    windowEndState;
        private transient ValueState<Long>    nextTimerState;
        private transient ValueState<String>  matchIdState;

        public KillParticipationProcessor(long emitIntervalMs) {
            this.emitIntervalMs = emitIntervalMs;
        }

        @Override
        public void open(Configuration parameters) {
            killsState       = getRuntimeContext().getMapState(
                    new MapStateDescriptor<>("kills",   Types.STRING, Types.INT));
            deathsState      = getRuntimeContext().getMapState(
                    new MapStateDescriptor<>("deaths",  Types.STRING, Types.INT));
            assistsState     = getRuntimeContext().getMapState(
                    new MapStateDescriptor<>("assists", Types.STRING, Types.INT));
            blueKillsState   = getRuntimeContext().getState(
                    new ValueStateDescriptor<>("blueKills",  Types.INT));
            redKillsState    = getRuntimeContext().getState(
                    new ValueStateDescriptor<>("redKills",   Types.INT));
            windowStartState = getRuntimeContext().getState(
                    new ValueStateDescriptor<>("winStart", Types.LONG));
            windowEndState   = getRuntimeContext().getState(
                    new ValueStateDescriptor<>("winEnd",   Types.LONG));
            nextTimerState   = getRuntimeContext().getState(
                    new ValueStateDescriptor<>("nextTimer", Types.LONG));
            matchIdState     = getRuntimeContext().getState(
                    new ValueStateDescriptor<>("matchId", Types.STRING));
        }

        @Override
        public void processElement(KillEvent event, Context ctx, Collector<KillParticipationResult> out)
                throws Exception {

            // -- Store matchId for use in helper methods --
            if (matchIdState.value() == null) {
                matchIdState.update(event.getMatchId());
            }

            // -- Accumulate counts --
            increment(killsState,  String.valueOf(event.getKillerId()));
            increment(deathsState, String.valueOf(event.getVictimId()));
            if (event.getAssistingParticipantIds() != null) {
                for (Integer aid : event.getAssistingParticipantIds()) {
                    increment(assistsState, String.valueOf(aid));
                }
            }

            if ("BLUE".equals(event.getKillerTeam())) {
                blueKillsState.update(blueKillsState.value() == null ? 1 : blueKillsState.value() + 1);
            } else {
                redKillsState.update(redKillsState.value() == null ? 1 : redKillsState.value() + 1);
            }

            // -- Track game-time window --
            long ts = event.getGameTimestamp();
            if (windowStartState.value() == null || ts < windowStartState.value()) windowStartState.update(ts);
            if (windowEndState.value()   == null || ts > windowEndState.value())   windowEndState.update(ts);

            // -- Register timer once per match --
            if (nextTimerState.value() == null) {
                long fireAt = ctx.timerService().currentProcessingTime() + emitIntervalMs;
                ctx.timerService().registerProcessingTimeTimer(fireAt);
                nextTimerState.update(fireAt);
                LOG.debug("KP timer registered for match={} fireAt=+{}ms", event.getMatchId(), emitIntervalMs);
            }
        }

        @Override
        public void onTimer(long timestamp, OnTimerContext ctx, Collector<KillParticipationResult> out)
                throws Exception {

            if (windowStartState.value() != null) {
                out.collect(buildSnapshot());
                LOG.debug("KP timer fired for match={}", matchIdState.value());
            }

            // Re-arm timer for continuous updates
            long fireAt = ctx.timerService().currentProcessingTime() + emitIntervalMs;
            ctx.timerService().registerProcessingTimeTimer(fireAt);
            nextTimerState.update(fireAt);
        }

        // -----------------------------------------------------------------------
        // Helpers
        // -----------------------------------------------------------------------

        private void increment(MapState<String, Integer> state, String key) throws Exception {
            state.put(key, state.contains(key) ? state.get(key) + 1 : 1);
        }

        private KillParticipationResult buildSnapshot() throws Exception {
            Map<Integer, Integer> kills   = toIntKeyMap(killsState);
            Map<Integer, Integer> deaths  = toIntKeyMap(deathsState);
            Map<Integer, Integer> assists = toIntKeyMap(assistsState);
            int blue = blueKillsState.value() == null ? 0 : blueKillsState.value();
            int red  = redKillsState.value()  == null ? 0 : redKillsState.value();
            return new KillParticipationResult(
                    matchIdState.value(),
                    windowStartState.value(),
                    windowEndState.value(),
                    kills, deaths, assists, blue, red);
        }

        private Map<Integer, Integer> toIntKeyMap(MapState<String, Integer> state) throws Exception {
            Map<Integer, Integer> map = new HashMap<>();
            for (Map.Entry<String, Integer> e : state.entries()) {
                map.put(Integer.parseInt(e.getKey()), e.getValue());
            }
            return map;
        }
    }

    // =========================================================================
    // Result POJO
    // =========================================================================

    public static class KillParticipationResult implements Serializable {
        public String matchId;
        public long windowStart;
        public long windowEnd;
        public Map<Integer, Integer> kills;
        public Map<Integer, Integer> deaths;
        public Map<Integer, Integer> assists;
        public int blueKills;
        public int redKills;

        public KillParticipationResult() {}

        public KillParticipationResult(String matchId, long windowStart, long windowEnd,
                                        Map<Integer, Integer> kills,
                                        Map<Integer, Integer> deaths,
                                        Map<Integer, Integer> assists,
                                        int blueKills, int redKills) {
            this.matchId     = matchId;
            this.windowStart = windowStart;
            this.windowEnd   = windowEnd;
            this.kills       = kills;
            this.deaths      = deaths;
            this.assists     = assists;
            this.blueKills   = blueKills;
            this.redKills    = redKills;
        }
    }

    // =========================================================================
    // Row POJO (one per participant, emitted by flatMap)
    // =========================================================================

    public static class KillParticipationRow implements Serializable {
        public String matchId;
        public long   windowStart;
        public long   windowEnd;
        public int    participantId;
        public int    kills;
        public int    deaths;
        public int    assists;
        public double killParticipation;
        public double kdaRatio;

        public KillParticipationRow() {}

        public KillParticipationRow(String matchId, long windowStart, long windowEnd,
                                     int participantId, int kills, int deaths, int assists,
                                     double killParticipation, double kdaRatio) {
            this.matchId           = matchId;
            this.windowStart       = windowStart;
            this.windowEnd         = windowEnd;
            this.participantId     = participantId;
            this.kills             = kills;
            this.deaths            = deaths;
            this.assists           = assists;
            this.killParticipation = killParticipation;
            this.kdaRatio          = kdaRatio;
        }
    }


    // =========================================================================

    private static class KillEventDeserializer
            extends AbstractDeserializationSchema<KillEvent> {
        private transient ObjectMapper mapper;

        @Override
        public KillEvent deserialize(byte[] message) throws IOException {
            if (mapper == null) {
                mapper = new ObjectMapper();
                mapper.registerModule(new JavaTimeModule());
            }
            return mapper.readValue(message, KillEvent.class);
        }
    }
}
