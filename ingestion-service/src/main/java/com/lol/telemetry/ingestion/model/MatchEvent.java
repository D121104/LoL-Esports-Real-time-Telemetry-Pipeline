package com.lol.telemetry.ingestion.model;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.util.List;

@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
@JsonIgnoreProperties(ignoreUnknown = true)
public class MatchEvent {

    private String type;
    private long timestamp;
    private Long realTimestamp;

    // CHAMPION_KILL / CHAMPION_SPECIAL_KILL
    private Integer killerId;
    private Integer victimId;
    private List<Integer> assistingParticipantIds;
    private String killType;
    private Integer bounty;
    private Integer shutdownBounty;
    private Integer killStreakLength;
    private ParticipantFrame.Position position;

    // ELITE_MONSTER_KILL
    private String monsterType;
    private String monsterSubType;
    // killerTeamId: team ID of the killer (100=Blue, 200=Red) — differs from teamId (owning team)
    private Integer killerTeamId;

    // BUILDING_KILL / TURRET_PLATE_DESTROYED
    // teamId here = the team that OWNED the destroyed building
    private Integer teamId;
    private String buildingType;
    private String towerType;
    private String laneType;

    // WARD_PLACED / WARD_KILL
    private String wardType;
    private Integer creatorId;

    // ITEM_PURCHASED / ITEM_SOLD / ITEM_DESTROYED
    private Integer participantId;
    private Integer itemId;

    // ITEM_UNDO
    private Integer afterId;
    private Integer beforeId;
    private Integer goldGain;

    // LEVEL_UP
    private Integer level;

    // SKILL_LEVEL_UP
    private Integer skillSlot;
    private String levelUpType;

    // GAME_END
    private Long gameId;
    private Integer winningTeam;

    // OBJECTIVE_BOUNTY_PRESTART
    private Long actualStartTime;
}
