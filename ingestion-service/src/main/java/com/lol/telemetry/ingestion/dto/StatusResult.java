package com.lol.telemetry.ingestion.dto;

import lombok.Builder;
import lombok.Data;

@Data
@Builder
public class StatusResult {
    private boolean isRunning;
    private long totalEventsSent;
}
