package com.lol.telemetry.ingestion.controller;

import com.lol.telemetry.ingestion.dto.*;
import com.lol.telemetry.ingestion.exception.AppException;
import com.lol.telemetry.ingestion.exception.ErrorCode;
import com.lol.telemetry.ingestion.model.MatchTimeline;
import com.lol.telemetry.ingestion.producer.KafkaEventProducer;
import com.lol.telemetry.ingestion.service.MatchSimulator;
import com.lol.telemetry.ingestion.service.RiotApiClient;
import com.lol.telemetry.ingestion.service.S3DataFetcher;
import com.lol.telemetry.ingestion.service.S3Uploader;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.web.bind.annotation.*;

import java.util.ArrayList;
import java.util.List;

@RestController
@RequestMapping("/api/v1/ingestion")
@Slf4j
@RequiredArgsConstructor
public class IngestionController {

    private final S3DataFetcher s3DataFetcher;
    private final S3Uploader s3Uploader;
    private final RiotApiClient riotApiClient;
    private final MatchSimulator matchSimulator;
    private final KafkaEventProducer kafkaProducer;

    @GetMapping("/status")
    public ApiResponse<StatusResult> getStatus() {
        return ApiResponse.<StatusResult>builder()
                .code(1000).message("OK")
                .result(StatusResult.builder()
                        .isRunning(matchSimulator.isRunning())
                        .totalEventsSent(kafkaProducer.getSentCount())
                        .build())
                .build();
    }

    @GetMapping("/matches")
    public ApiResponse<List<String>> listMatches(
            @RequestParam(defaultValue = "raw/") String prefix) {
        return ApiResponse.<List<String>>builder()
                .code(1000)
                .result(s3DataFetcher.listMatchFiles(prefix))
                .build();
    }

    @PostMapping("/simulate/s3")
    public ApiResponse<SimulationResult> simulateFromS3(
            @RequestParam(defaultValue = "raw/lck/2024/") String prefix) {
        if (matchSimulator.isRunning()) throw new AppException(ErrorCode.SIMULATION_ALREADY_RUNNING);
        List<MatchTimeline> timelines = s3DataFetcher.fetchAllTimelines(prefix);
        if (timelines.isEmpty()) throw new AppException(ErrorCode.TIMELINE_NOT_FOUND);
        List<String> matchIds = new ArrayList<>();
        for (MatchTimeline t : timelines) {
            matchSimulator.simulateMatch(t);
            matchIds.add(t.getMetadata().getMatchId());
        }
        return ApiResponse.<SimulationResult>builder()
                .code(1000)
                .message("Simulation started for " + timelines.size() + " matches")
                .result(SimulationResult.builder()
                        .status("started").matchCount(timelines.size()).matchIds(matchIds)
                        .build())
                .build();
    }

    @PostMapping("/simulate/fast")
    public ApiResponse<SimulationResult> simulateFast(
            @RequestParam(defaultValue = "raw/lck/2024/") String prefix) {
        List<MatchTimeline> timelines = s3DataFetcher.fetchAllTimelines(prefix);
        for (MatchTimeline t : timelines) matchSimulator.simulateMatchFast(t);
        return ApiResponse.<SimulationResult>builder()
                .code(1000).message("Fast simulation completed")
                .result(SimulationResult.builder()
                        .status("completed").matchCount(timelines.size())
                        .totalEventsSent(kafkaProducer.getSentCount())
                        .build())
                .build();
    }

    @PostMapping("/simulate/riot-api")
    public ApiResponse<SimulationResult> simulateFromRiotApi(
            @RequestParam String gameName,
            @RequestParam String tagLine,
            @RequestParam(defaultValue = "5") int matchCount) {
        if (matchSimulator.isRunning()) throw new AppException(ErrorCode.SIMULATION_ALREADY_RUNNING);
        List<MatchTimeline> timelines = riotApiClient.fetchPlayerMatchTimelines(gameName, tagLine, matchCount);
        if (timelines.isEmpty()) throw new AppException(ErrorCode.TIMELINE_NOT_FOUND);
        List<String> matchIds = new ArrayList<>();
        for (MatchTimeline t : timelines) {
            matchSimulator.simulateMatch(t);
            matchIds.add(t.getMetadata().getMatchId());
        }
        return ApiResponse.<SimulationResult>builder()
                .code(1000).message("Simulation started for " + gameName + "#" + tagLine)
                .result(SimulationResult.builder()
                        .status("started").matchCount(timelines.size()).matchIds(matchIds)
                        .build())
                .build();
    }

    @PostMapping("/ingest/match")
    public ApiResponse<IngestResult> ingestMatchToS3(
            @RequestParam String matchId,
            @RequestParam(defaultValue = "2024") String year) {
        MatchTimeline timeline = riotApiClient.getMatchTimeline(matchId);
        if (timeline == null) throw new AppException(ErrorCode.MATCH_NOT_FOUND);
        String s3Key = s3Uploader.uploadTimeline(timeline, year);
        return ApiResponse.<IngestResult>builder()
                .code(1000).message("Match uploaded to S3")
                .result(IngestResult.builder()
                        .status("uploaded").matchId(matchId).s3Key(s3Key)
                        .frames(timeline.getInfo().getFrames().size())
                        .build())
                .build();
    }

    @PostMapping("/ingest/player")
    public ApiResponse<PipelineResult> ingestPlayerMatchesToS3(
            @RequestParam String gameName,
            @RequestParam String tagLine,
            @RequestParam(defaultValue = "5") int matchCount,
            @RequestParam(defaultValue = "2024") String year,
            @RequestParam(defaultValue = "false") boolean simulate) {

        List<String> uploadedKeys = new ArrayList<>();
        List<String> failedIds    = new ArrayList<>();
        int simulated = 0;

        for (MatchTimeline t : riotApiClient.fetchPlayerMatchTimelines(gameName, tagLine, matchCount)) {
            String mid = t.getMetadata().getMatchId();
            try {
                uploadedKeys.add(s3Uploader.uploadTimeline(t, year));
                if (simulate && !matchSimulator.isRunning()) {
                    matchSimulator.simulateMatch(t);
                    simulated++;
                }
            } catch (Exception e) {
                log.error("Ingest failed for {}: {}", mid, e.getMessage());
                failedIds.add(mid);
            }
        }

        return ApiResponse.<PipelineResult>builder()
                .code(1000).message("Ingestion completed for " + gameName + "#" + tagLine)
                .result(PipelineResult.builder()
                        .status("completed").player(gameName + "#" + tagLine)
                        .uploaded(uploadedKeys.size()).simulated(simulated)
                        .failed(failedIds.size()).s3Keys(uploadedKeys).failedIds(failedIds)
                        .build())
                .build();
    }

    @PostMapping("/ingest/player/simulate")
    public ApiResponse<PipelineResult> ingestAndSimulate(
            @RequestParam String gameName,
            @RequestParam String tagLine,
            @RequestParam(defaultValue = "3") int matchCount,
            @RequestParam(defaultValue = "2024") String year) {

        if (matchSimulator.isRunning()) throw new AppException(ErrorCode.SIMULATION_ALREADY_RUNNING);
        log.info("Full pipeline: Riot API → S3 → Simulate for {}#{}", gameName, tagLine);

        List<String> uploadedKeys = new ArrayList<>();
        List<String> simulatedIds = new ArrayList<>();
        List<String> failedIds    = new ArrayList<>();

        for (MatchTimeline t : riotApiClient.fetchPlayerMatchTimelines(gameName, tagLine, matchCount)) {
            String mid = t.getMetadata().getMatchId();
            try {
                uploadedKeys.add(s3Uploader.uploadTimeline(t, year));
                matchSimulator.simulateMatch(t);
                simulatedIds.add(mid);
            } catch (Exception e) {
                log.error("Pipeline failed for {}: {}", mid, e.getMessage());
                failedIds.add(mid);
            }
        }

        return ApiResponse.<PipelineResult>builder()
                .code(1000).message("Pipeline started, events streaming to Kafka in real-time")
                .result(PipelineResult.builder()
                        .status("started").player(gameName + "#" + tagLine)
                        .uploaded(uploadedKeys.size()).simulated(simulatedIds.size())
                        .failed(failedIds.size()).s3Keys(uploadedKeys)
                        .simulatedIds(simulatedIds).failedIds(failedIds)
                        .build())
                .build();
    }
}
