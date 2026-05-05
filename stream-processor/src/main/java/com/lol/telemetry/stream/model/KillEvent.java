package com.lol.telemetry.stream.model;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.io.Serializable;
import java.time.Instant;
import java.util.List;

@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
@JsonIgnoreProperties(ignoreUnknown = true)
public class KillEvent implements Serializable {

    private String matchId;
    private long gameTimestamp;
    private int killerId;
    private int victimId;
    private List<Integer> assistingParticipantIds;
    private String killerTeam;
    private String victimTeam;
    private int positionX;
    private int positionY;
    private int bountyGold;
    private String killType;
    private Instant eventTime;
}
