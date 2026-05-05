package com.lol.telemetry.ingestion.model.dto;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.time.Instant;
import java.util.List;

@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class RawMatchEvent {

    private String matchId;
    private String eventType;
    private long gameTimestamp;
    private int frameIndex;

    private Integer killerId;
    private Integer victimId;
    private List<Integer> assistingParticipantIds;
    private Integer bountyGold;
    private Integer shutdownBounty;
    private Integer killStreakLength;
    private String killType;

    private String monsterType;
    private String monsterSubType;
    private Integer killerTeamId;

    private String buildingType;
    private String towerType;
    private String laneType;
    // buildingTeamId = team that OWNED the building (not the killer)
    private Integer buildingTeamId;

    private Integer participantId;
    private Integer itemId;
    private Integer afterId;
    private Integer beforeId;
    private Integer goldGain;

    private String wardType;
    private Integer creatorId;

    private Integer level;
    private Integer skillSlot;
    private String levelUpType;

    private Long gameId;
    private Integer winningTeam;
    private Long realTimestamp;

    private Long actualStartTime;

    private Integer positionX;
    private Integer positionY;

    private Instant eventTime;
}
