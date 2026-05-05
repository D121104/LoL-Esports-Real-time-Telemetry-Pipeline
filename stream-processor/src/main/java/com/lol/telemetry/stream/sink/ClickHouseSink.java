package com.lol.telemetry.stream.sink;

import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.functions.sink.RichSinkFunction;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.Serializable;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.util.ArrayList;
import java.util.List;

/**
 * Generic ClickHouse sink function for Flink.
 * Supports batch inserts with configurable batch size and retry logic.
 *
 * @param <T> The type of elements to write to ClickHouse
 */
public class ClickHouseSink<T> extends RichSinkFunction<T> {

    private static final Logger LOG = LoggerFactory.getLogger(ClickHouseSink.class);

    private final String jdbcUrl;
    private final String username;
    private final String password;
    private final String insertSql;
    private final StatementSetter<T> statementSetter;

    private static final int BATCH_SIZE = 10;           // flush every 10 records
    private static final long FLUSH_INTERVAL_MS = 2000; // or every 2 seconds
    private static final int MAX_RETRIES = 3;

    private transient Connection connection;
    private transient List<T> buffer;
    private transient long lastFlushTime;

    public ClickHouseSink(String jdbcUrl, String username, String password,
                           String insertSql, StatementSetter<T> statementSetter) {
        this.jdbcUrl = jdbcUrl;
        this.username = username;
        this.password = password;
        this.insertSql = insertSql;
        this.statementSetter = statementSetter;
    }

    @Override
    public void open(Configuration parameters) throws Exception {
        super.open(parameters);
        buffer = new ArrayList<>();
        lastFlushTime = System.currentTimeMillis();
        connectWithRetry();
        LOG.info("ClickHouse sink initialized: {}", jdbcUrl);
    }

    @Override
    public void invoke(T value, Context context) throws Exception {
        buffer.add(value);

        long now = System.currentTimeMillis();
        if (buffer.size() >= BATCH_SIZE || (now - lastFlushTime) >= FLUSH_INTERVAL_MS) {
            flush();
            lastFlushTime = now;
        }
    }

    @Override
    public void close() throws Exception {
        if (!buffer.isEmpty()) {
            flush();
        }
        if (connection != null && !connection.isClosed()) {
            connection.close();
            LOG.info("ClickHouse connection closed");
        }
        super.close();
    }

    /**
     * Flush buffered records to ClickHouse in a batch.
     */
    private void flush() throws Exception {
        if (buffer.isEmpty()) return;

        for (int attempt = 1; attempt <= MAX_RETRIES; attempt++) {
            try {
                if (connection == null || connection.isClosed()) {
                    connectWithRetry();
                }

                try (PreparedStatement ps = connection.prepareStatement(insertSql)) {
                    for (T element : buffer) {
                        statementSetter.set(ps, element);
                        ps.addBatch();
                    }
                    ps.executeBatch();
                }

                LOG.debug("Flushed {} records to ClickHouse", buffer.size());
                buffer.clear();
                return;

            } catch (Exception e) {
                LOG.warn("ClickHouse flush attempt {}/{} failed: {}", attempt, MAX_RETRIES, e.getMessage());

                if (attempt == MAX_RETRIES) {
                    LOG.error("All retry attempts exhausted. Dropping {} records.", buffer.size());
                    buffer.clear();
                    throw e;
                }

                // Reconnect before retry
                try {
                    if (connection != null) connection.close();
                } catch (Exception ignored) {}
                connection = null;
                Thread.sleep(1000L * attempt); // Exponential backoff
            }
        }
    }

    private void connectWithRetry() throws Exception {
        for (int attempt = 1; attempt <= MAX_RETRIES; attempt++) {
            try {
                connection = DriverManager.getConnection(jdbcUrl, username, password);
                LOG.info("Connected to ClickHouse (attempt {})", attempt);
                return;
            } catch (Exception e) {
                LOG.warn("ClickHouse connection attempt {}/{} failed", attempt, MAX_RETRIES);
                if (attempt == MAX_RETRIES) throw e;
                Thread.sleep(2000L * attempt);
            }
        }
    }

    /**
     * Functional interface for setting PreparedStatement parameters.
     */
    @FunctionalInterface
    public interface StatementSetter<T> extends Serializable {
        void set(PreparedStatement ps, T element) throws Exception;
    }
}
