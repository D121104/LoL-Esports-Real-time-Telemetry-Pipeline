package com.lol.telemetry.ingestion.dto;

import lombok.Builder;
import lombok.Data;

@Data
@Builder
public class IngestResult {
    private String status;
    private String matchId;
    private String s3Key;
    private int frames;
}
