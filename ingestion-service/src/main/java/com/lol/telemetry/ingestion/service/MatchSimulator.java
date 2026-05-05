package com.lol.telemetry.ingestion.service;

import com.lol.telemetry.ingestion.model.MatchEvent;
import com.lol.telemetry.ingestion.model.MatchTimeline;
import com.lol.telemetry.ingestion.model.TimelineFrame;
import com.lol.telemetry.ingestion.producer.KafkaEventProducer;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

import java.util.List;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Match Simulator - Core replay engine.
 * 
 * Reads a match timeline and "replays" events into Kafka following the exact
 * in-game timestamps, but at a configurable speed multiplier.
 * This simulates real-time data streaming from a live match.
 * 
 * Example: speed=10.0 means a 30-minute game replays in 3 minutes.
 */
@Service
@Slf4j
@RequiredArgsConstructor
public class MatchSimulator {

    private final KafkaEventProducer kafkaProducer;
    private final DataValidator dataValidator;

    @Value("${simulator.speed-multiplier:10.0}")
    private double speedMultiplier;

    private final ScheduledExecutorService scheduler = Executors.newScheduledThreadPool(4);
    private final AtomicBoolean isRunning = new AtomicBoolean(false);

    /**
     * Start simulating a match by replaying its timeline events.
     * Events are emitted at the correct game timestamp, adjusted by speedMultiplier.
     */
    public void simulateMatch(MatchTimeline timeline) {
        if (timeline == null || timeline.getInfo() == null || timeline.getInfo().getFrames() == null) {
            log.error("Cannot simulate null or empty timeline");
            return;
        }

        String matchId = timeline.getMetadata().getMatchId();
        List<TimelineFrame> frames = timeline.getInfo().getFrames();

        // Validate timestamp ordering
        if (!dataValidator.validateTimestampOrdering(frames)) {
            log.error("Timeline has invalid timestamp ordering for match {}, aborting simulation", matchId);
            return;
        }

        isRunning.set(true);
        AtomicInteger processedFrames = new AtomicInteger(0);
        int totalFrames = frames.size();

        log.info("========================================");
        log.info("Starting match simulation: {}", matchId);
        double estimatedDuration = frames.get(frames.size() - 1).getTimestamp() / 1000.0 / speedMultiplier;
        log.info("Total frames: {}, Speed: {}x, Estimated duration: {}s",
                totalFrames, speedMultiplier, String.format("%.1f", estimatedDuration));
        log.info("========================================");

        for (int i = 0; i < frames.size(); i++) {
            final int frameIndex = i;
            TimelineFrame frame = frames.get(i);

            // Calculate delay based on game timestamp and speed multiplier
            long delayMs = (long) (frame.getTimestamp() / speedMultiplier);

            scheduler.schedule(() -> {
                try {
                    processFrame(matchId, frameIndex, frame, totalFrames, processedFrames);
                } catch (Exception e) {
                    log.error("Error processing frame {} for match {}: {}",
                            frameIndex, matchId, e.getMessage(), e);
                }
            }, delayMs, TimeUnit.MILLISECONDS);
        }
    }

    /**
     * Process a single frame: validate, clean, and emit events.
     */
    private void processFrame(String matchId, int frameIndex, TimelineFrame frame,
                               int totalFrames, AtomicInteger processedFrames) {
        // Validate frame
        if (!dataValidator.validateFrame(frame)) {
            log.warn("Skipping invalid frame {} for match {}", frameIndex, matchId);
            return;
        }

        // Clean events
        List<MatchEvent> events = frame.getEvents() != null ?
                dataValidator.cleanseEvents(frame.getEvents()) : List.of();

        // Filter valid events
        List<MatchEvent> validEvents = events.stream()
                .filter(dataValidator::validateEvent)
                .toList();

        int invalidCount = events.size() - validEvents.size();
        if (invalidCount > 0) {
            log.info("Frame {}: Filtered out {} invalid events", frameIndex, invalidCount);
        }

        // Send to Kafka
        kafkaProducer.processFrame(matchId, frameIndex, frame, validEvents);

        int completed = processedFrames.incrementAndGet();
        double gameMinute = frame.getTimestamp() / 60000.0;

        log.info("[Match: {}] Frame {}/{} | Game time: {}min | Events: {} | Kafka total sent: {}",
                matchId, completed, totalFrames, String.format("%.1f", gameMinute),
                validEvents.size(), kafkaProducer.getSentCount());

        // Log match completion
        if (completed == totalFrames) {
            log.info("========================================");
            log.info("Match simulation COMPLETE: {}", matchId);
            log.info("Total Kafka messages sent: {}", kafkaProducer.getSentCount());
            log.info("========================================");
            isRunning.set(false);
        }
    }

    /**
     * Simulate a match in "fast mode" — all frames emitted immediately without delay.
     * Useful for bulk processing or testing.
     */
    public void simulateMatchFast(MatchTimeline timeline) {
        if (timeline == null || timeline.getInfo() == null) {
            log.error("Cannot simulate null timeline");
            return;
        }

        String matchId = timeline.getMetadata().getMatchId();
        List<TimelineFrame> frames = timeline.getInfo().getFrames();

        log.info("Fast-mode simulation for match {}: {} frames", matchId, frames.size());

        AtomicInteger processedFrames = new AtomicInteger(0);

        for (int i = 0; i < frames.size(); i++) {
            processFrame(matchId, i, frames.get(i), frames.size(), processedFrames);
        }
    }

    public boolean isRunning() {
        return isRunning.get();
    }

    public void shutdown() {
        scheduler.shutdown();
        try {
            if (!scheduler.awaitTermination(30, TimeUnit.SECONDS)) {
                scheduler.shutdownNow();
            }
        } catch (InterruptedException e) {
            scheduler.shutdownNow();
            Thread.currentThread().interrupt();
        }
    }
}
