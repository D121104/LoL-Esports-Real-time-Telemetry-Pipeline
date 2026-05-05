package com.lol.telemetry.ingestion.dto;

import lombok.Builder;
import lombok.Data;

import java.util.List;

@Data
@Builder
public class PipelineResult {
    private String status;
    private String player;
    private int uploaded;
    private int simulated;
    private int failed;
    private List<String> s3Keys;
    private List<String> simulatedIds;
    private List<String> failedIds;
}
