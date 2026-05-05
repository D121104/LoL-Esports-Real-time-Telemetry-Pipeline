package com.lol.telemetry.ingestion.dto;

import lombok.Builder;
import lombok.Data;

import java.util.List;

@Data
@Builder
public class SimulationResult {
    private String status;
    private int matchCount;
    private long totalEventsSent;
    private List<String> matchIds;
}
