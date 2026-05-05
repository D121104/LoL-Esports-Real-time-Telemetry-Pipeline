package com.lol.telemetry.stream.model;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.io.Serializable;
import java.time.Instant;

/**
 * Raw match event consumed from Kafka 'match-events' topic.
 *
 * participantId 1-5 = Blue team, 6-10 = Red team.
 * killerTeamId = team that made the kill (100=Blue, 200=Red).
 * buildingTeamId = team that OWNED the destroyed building.
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
@JsonIgnoreProperties(ignoreUnknown = true)
public class RawMatchEvent implements Serializable {

    private String matchId;
    private String eventType;
    private long gameTimestamp;
    private int frameIndex;

    private Integer killerId;
    private Integer victimId;
    private Integer[] assistingParticipantIds;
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

    public boolean isBlueWin() {
        return winningTeam != null && winningTeam == 100;
    }

    /**
     * Resolves killer team label from killerTeamId (Riot API field) or participantId convention.
     * Preferred: killerTeamId (explicit). Fallback: participantId 1-5 = BLUE, 6-10 = RED.
     */
    public String getKillerTeamLabel() {
        if (killerTeamId != null) return killerTeamId == 100 ? "BLUE" : "RED";
        if (killerId != null && killerId > 0) return killerId <= 5 ? "BLUE" : "RED";
        return "UNKNOWN";
    }
}
