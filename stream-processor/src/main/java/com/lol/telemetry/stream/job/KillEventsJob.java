package com.lol.telemetry.stream.job;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import com.lol.telemetry.stream.model.KillEvent;
import com.lol.telemetry.stream.sink.ClickHouseSink;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.serialization.AbstractDeserializationSchema;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.sql.Timestamp;
import java.time.Duration;
import java.util.List;

/**
 * Flink job that consumes raw kill events from Kafka and writes every
 * individual
 * kill record directly to {@code lol_telemetry.match_kill_events} in
 * ClickHouse.
 *
 * <p>
 * No windowing or aggregation — each Kafka record produces exactly one row.
 */
public class KillEventsJob {

    private static final Logger LOG = LoggerFactory.getLogger(KillEventsJob.class);

    public static void build(StreamExecutionEnvironment env,
            String kafkaBootstrap,
            String clickhouseUrl,
            String clickhouseUser,
            String clickhousePassword) {

        LOG.info("Building KillEventsJob (raw events → match_kill_events)...");

        KafkaSource<KillEvent> source = KafkaSource.<KillEvent>builder()
                .setBootstrapServers(kafkaBootstrap)
                .setTopics("kill-events")
                .setGroupId("flink-kill-events-consumer")
                .setStartingOffsets(OffsetsInitializer.earliest())
                .setValueOnlyDeserializer(new KillEventDeserializer())
                .build();

        WatermarkStrategy<KillEvent> watermarkStrategy = WatermarkStrategy
                .<KillEvent>forBoundedOutOfOrderness(Duration.ofSeconds(5))
                .withTimestampAssigner((event, ts) -> event.getGameTimestamp());

        DataStream<KillEvent> killStream = env
                .fromSource(source, watermarkStrategy, "Kill Events Raw Source")
                .name("kill-events-raw-source");

        // Log events for observability
        DataStream<KillEvent> processedStream = killStream
                .map(event -> {
                    LOG.debug("Kill event: matchId={} killer={} victim={} team={}",
                            event.getMatchId(), event.getKillerId(),
                            event.getVictimId(), event.getKillerTeam());
                    return event;
                })
                .name("kill-events-logger");

        // Sink: one row per kill event
        String insertSql = "INSERT INTO lol_telemetry.match_kill_events " +
                "(match_id, game_timestamp, killer_id, victim_id, assisting_ids, " +
                "kill_type, position_x, position_y, bounty_gold, killer_team, event_time) " +
                "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, now64(3))";

        processedStream.addSink(new ClickHouseSink<>(
                clickhouseUrl, clickhouseUser, clickhousePassword,
                insertSql,
                (ps, event) -> {
                    // Build assisting IDs as short[] for Array(UInt16)
                    List<Integer> rawIds = event.getAssistingParticipantIds();
                    short[] assistingIds = new short[0];
                    if (rawIds != null && !rawIds.isEmpty()) {
                        assistingIds = new short[rawIds.size()];
                        for (int i = 0; i < rawIds.size(); i++) {
                            assistingIds[i] = rawIds.get(i).shortValue();
                        }
                    }

                    ps.setString(1, event.getMatchId());
                    ps.setTimestamp(2, new Timestamp(event.getGameTimestamp()));
                    ps.setInt(3, event.getKillerId());
                    ps.setInt(4, event.getVictimId());
                    ps.setObject(5, assistingIds);
                    ps.setString(6, event.getKillType() != null ? event.getKillType() : "KILL_SINGLE");
                    ps.setInt(7, event.getPositionX());
                    ps.setInt(8, event.getPositionY());
                    ps.setInt(9, event.getBountyGold());
                    ps.setString(10, event.getKillerTeam() != null ? event.getKillerTeam() : "UNKNOWN");
                })).name("clickhouse-kill-events-sink");

        LOG.info("KillEventsJob configured successfully");
    }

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
