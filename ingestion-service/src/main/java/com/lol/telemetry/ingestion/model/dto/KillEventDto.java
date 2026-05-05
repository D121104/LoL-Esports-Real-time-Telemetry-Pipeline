package com.lol.telemetry.ingestion.model.dto;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.time.Instant;
import java.util.List;

/**
 * DTO for kill events sent to Kafka 'kill-events' topic.
 * Enriched with team information for downstream aggregation.
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class KillEventDto {

    private String matchId;
    private long gameTimestamp;
    private int killerId;
    private int victimId;
    private List<Integer> assistingParticipantIds;
    private String killerTeam;    // BLUE or RED
    private String victimTeam;    // BLUE or RED
    private int positionX;
    private int positionY;
    private int bountyGold;
    private String killType;
    private Instant eventTime;
}
