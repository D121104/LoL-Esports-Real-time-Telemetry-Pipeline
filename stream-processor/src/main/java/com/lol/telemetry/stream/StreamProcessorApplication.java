package com.lol.telemetry.stream;

import com.lol.telemetry.stream.job.GoldDiffStreamJob;
import com.lol.telemetry.stream.job.KillEventsJob;
import com.lol.telemetry.stream.job.KillParticipationJob;
import com.lol.telemetry.stream.job.MatchSummaryJob;
import com.lol.telemetry.stream.job.WinProbabilityJob;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Main entry point for the Flink Stream Processor.
 * Launches all stream processing jobs:
 * 1. Gold Differential calculation
 * 2. Kill Events raw sink
 * 3. Kill Participation aggregation (stateful, timer-based)
 * 4. Win Probability prediction
 * 5. Match Summary aggregation
 */
public class StreamProcessorApplication {

    private static final Logger LOG = LoggerFactory.getLogger(StreamProcessorApplication.class);

    private static final String KAFKA_BOOTSTRAP = System.getenv().getOrDefault("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092");
    private static final String CLICKHOUSE_URL = System.getenv().getOrDefault("CLICKHOUSE_URL", "jdbc:clickhouse://localhost:8123/lol_telemetry");
    private static final String CLICKHOUSE_USER = System.getenv().getOrDefault("CLICKHOUSE_USER", "default");
    private static final String CLICKHOUSE_PASSWORD = System.getenv().getOrDefault("CLICKHOUSE_PASSWORD", "clickhouse123");

    public static void main(String[] args) throws Exception {
        LOG.info("==========================================================");
        LOG.info("  LoL Telemetry Stream Processor - Starting...");
        LOG.info("  Kafka: {}", KAFKA_BOOTSTRAP);
        LOG.info("  ClickHouse: {}", CLICKHOUSE_URL);
        LOG.info("==========================================================");

        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();

        // Enable checkpointing for fault tolerance (every 10 seconds)
        env.enableCheckpointing(10000);

        // Configure parallelism
        env.setParallelism(2);

        // Launch jobs
        GoldDiffStreamJob.build(env, KAFKA_BOOTSTRAP, CLICKHOUSE_URL, CLICKHOUSE_USER, CLICKHOUSE_PASSWORD);
        KillEventsJob.build(env, KAFKA_BOOTSTRAP, CLICKHOUSE_URL, CLICKHOUSE_USER, CLICKHOUSE_PASSWORD);
        KillParticipationJob.build(env, KAFKA_BOOTSTRAP, CLICKHOUSE_URL, CLICKHOUSE_USER, CLICKHOUSE_PASSWORD);
        WinProbabilityJob.build(env, KAFKA_BOOTSTRAP, CLICKHOUSE_URL, CLICKHOUSE_USER, CLICKHOUSE_PASSWORD);
        MatchSummaryJob.build(env, KAFKA_BOOTSTRAP, CLICKHOUSE_URL, CLICKHOUSE_USER, CLICKHOUSE_PASSWORD);

        LOG.info("All stream processing jobs configured. Executing...");
        env.execute("LoL Telemetry Stream Processing");
    }
}
