package com.lol.telemetry.ingestion.model.dto;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.time.Instant;

/**
 * DTO for gold update events sent to Kafka 'gold-updates' topic.
 * Contains per-team gold data at a specific game timestamp.
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class GoldUpdateEvent {

    private String matchId;
    private long gameTimestamp;
    private int frameIndex;
    private long teamBlueGold;
    private long teamRedGold;
    private long goldDiff;
    private double goldDiffPercentage;
    private Instant eventTime;

    // Per-participant gold for detailed analysis
    private long[] bluePlayerGold;  // [top, jg, mid, adc, sup]
    private long[] redPlayerGold;   // [top, jg, mid, adc, sup]
}
