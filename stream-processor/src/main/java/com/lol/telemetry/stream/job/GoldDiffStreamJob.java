package com.lol.telemetry.stream.job;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import com.lol.telemetry.stream.model.GoldDiffEvent;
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

/**
 * Flink job that consumes gold update events from Kafka,
 * processes them in tumbling windows, and sinks the results to ClickHouse.
 *
 * Computes real-time Gold Differential between teams per second.
 */
public class GoldDiffStreamJob {

        private static final Logger LOG = LoggerFactory.getLogger(GoldDiffStreamJob.class);

        public static void build(StreamExecutionEnvironment env,
                        String kafkaBootstrap,
                        String clickhouseUrl,
                        String clickhouseUser,
                        String clickhousePassword) {

                LOG.info("Building GoldDiffStreamJob...");

                // Kafka Source
                KafkaSource<GoldDiffEvent> source = KafkaSource.<GoldDiffEvent>builder()
                                .setBootstrapServers(kafkaBootstrap)
                                .setTopics("gold-updates")
                                .setGroupId("flink-gold-diff-consumer")
                                .setStartingOffsets(OffsetsInitializer.earliest())
                                .setValueOnlyDeserializer(new GoldDiffDeserializer())
                                .build();

                // Watermark strategy with bounded out-of-orderness
                WatermarkStrategy<GoldDiffEvent> watermarkStrategy = WatermarkStrategy
                                .<GoldDiffEvent>forBoundedOutOfOrderness(Duration.ofSeconds(5))
                                .withTimestampAssigner((event, timestamp) -> event.getGameTimestamp());

                // Build stream
                DataStream<GoldDiffEvent> goldStream = env
                                .fromSource(source, watermarkStrategy, "Gold Updates Kafka Source")
                                .name("gold-updates-source");

                // Log and forward to ClickHouse
                DataStream<GoldDiffEvent> processedStream = goldStream
                                .map(event -> {
                                        LOG.debug("Gold diff event: matchId={}, timestamp={}, diff={}",
                                                        event.getMatchId(), event.getGameTimestamp(),
                                                        event.getGoldDiff());
                                        return event;
                                })
                                .name("gold-diff-logger");

                // Sink to ClickHouse
                String insertSql = "INSERT INTO lol_telemetry.match_gold_diff " +
                                "(match_id, game_timestamp, frame_index, team_blue_gold, team_red_gold, " +
                                "gold_diff, gold_diff_pct, event_time) VALUES (?, ?, ?, ?, ?, ?, ?, now64(3))";

                processedStream.addSink(new ClickHouseSink<>(
                                clickhouseUrl, clickhouseUser, clickhousePassword,
                                insertSql,
                                (ps, event) -> {
                                        ps.setString(1, event.getMatchId());
                                        ps.setTimestamp(2, new Timestamp(event.getGameTimestamp()));
                                        ps.setInt(3, event.getFrameIndex());
                                        ps.setLong(4, event.getTeamBlueGold());
                                        ps.setLong(5, event.getTeamRedGold());
                                        ps.setLong(6, event.getGoldDiff());
                                        ps.setDouble(7, event.getGoldDiffPercentage());
                                })).name("clickhouse-gold-diff-sink");

                LOG.info("GoldDiffStreamJob configured successfully");
        }

        /**
         * JSON Deserializer for GoldDiffEvent.
         */
        private static class GoldDiffDeserializer extends AbstractDeserializationSchema<GoldDiffEvent> {
                private transient ObjectMapper mapper;

                @Override
                public GoldDiffEvent deserialize(byte[] message) throws IOException {
                        if (mapper == null) {
                                mapper = new ObjectMapper();
                                mapper.registerModule(new JavaTimeModule());
                        }
                        return mapper.readValue(message, GoldDiffEvent.class);
                }
        }
}
