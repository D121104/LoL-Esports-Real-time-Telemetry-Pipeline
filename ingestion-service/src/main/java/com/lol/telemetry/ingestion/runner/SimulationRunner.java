package com.lol.telemetry.ingestion.runner;

import com.lol.telemetry.ingestion.model.MatchTimeline;
import com.lol.telemetry.ingestion.service.MatchSimulator;
import com.lol.telemetry.ingestion.service.S3DataFetcher;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.CommandLineRunner;
import org.springframework.stereotype.Component;

import java.util.List;

/**
 * Auto-starts match simulation on application startup if enabled.
 * Loads match data from S3 and begins replaying events.
 */
@Component
@Slf4j
@RequiredArgsConstructor
public class SimulationRunner implements CommandLineRunner {

    private final S3DataFetcher s3DataFetcher;
    private final MatchSimulator matchSimulator;

    @Value("${simulator.enabled:false}")
    private boolean simulatorEnabled;

    @Value("${simulator.source:s3}")
    private String dataSource;

    @Override
    public void run(String... args) {
        if (!simulatorEnabled) {
            log.info("Match simulator is DISABLED. Use REST API to trigger simulation manually.");
            log.info("Endpoints:");
            log.info("  POST /api/v1/ingestion/simulate/s3");
            log.info("  POST /api/v1/ingestion/simulate/riot-api?gameName=Faker&tagLine=KR1");
            log.info("  POST /api/v1/ingestion/simulate/fast");
            log.info("  GET  /api/v1/ingestion/status");
            return;
        }

        log.info("=== Auto-starting Match Simulation (source: {}) ===", dataSource);

        try {
            if ("s3".equalsIgnoreCase(dataSource)) {
                List<MatchTimeline> timelines = s3DataFetcher.fetchAllTimelines("raw/lck/2024/");

                if (timelines.isEmpty()) {
                    log.warn("No match timelines found in S3. Upload data first or use Riot API.");
                    return;
                }

                for (MatchTimeline timeline : timelines) {
                    matchSimulator.simulateMatch(timeline);
                }

                log.info("Simulation started for {} matches", timelines.size());
            } else {
                log.info("Source '{}' not supported for auto-start. Use REST API.", dataSource);
            }
        } catch (Exception e) {
            log.error("Failed to auto-start simulation: {}. Infrastructure may not be ready yet.",
                    e.getMessage());
            log.info("You can trigger simulation manually via REST API when ready.");
        }
    }
}
