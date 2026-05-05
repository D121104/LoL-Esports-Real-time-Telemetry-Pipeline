package com.lol.telemetry.ingestion.model;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

/**
 * Participant state at a given frame.
 *
 * NOTE: participantId 1-5 = Blue team, 6-10 = Red team.
 * teamId does NOT exist in Riot API participantFrames.
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
@JsonIgnoreProperties(ignoreUnknown = true)
public class ParticipantFrame {

    private int participantId;
    private long totalGold;
    private long currentGold;
    private int level;
    private long xp;
    private int minionsKilled;
    private int jungleMinionsKilled;
    private Position position;
    private int goldPerSecond;
    private long timeEnemySpentControlled;
    private ChampionStats championStats;
    private DamageStats damageStats;

    @Data
    @Builder
    @NoArgsConstructor
    @AllArgsConstructor
    @JsonIgnoreProperties(ignoreUnknown = true)
    public static class Position {
        private int x;
        private int y;
    }

    @Data
    @Builder
    @NoArgsConstructor
    @AllArgsConstructor
    @JsonIgnoreProperties(ignoreUnknown = true)
    public static class ChampionStats {
        private int abilityHaste;
        private int abilityPower;
        private int armor;
        private int armorPen;
        private int armorPenPercent;
        private int attackDamage;
        private int attackSpeed;
        private int bonusArmorPenPercent;
        private int bonusMagicPenPercent;
        private int ccReduction;
        private int cooldownReduction;
        private int health;
        private int healthMax;
        private int healthRegen;
        private int lifesteal;
        private int magicPen;
        private int magicPenPercent;
        private int magicResist;
        private int movementSpeed;
        private int omnivamp;
        private int physicalVamp;
        private int power;
        private int powerMax;
        private int powerRegen;
        private int spellVamp;
    }

    @Data
    @Builder
    @NoArgsConstructor
    @AllArgsConstructor
    @JsonIgnoreProperties(ignoreUnknown = true)
    public static class DamageStats {
        private long magicDamageDone;
        private long magicDamageDoneToChampions;
        private long magicDamageTaken;
        private long physicalDamageDone;
        private long physicalDamageDoneToChampions;
        private long physicalDamageTaken;
        private long totalDamageDone;
        private long totalDamageDoneToChampions;
        private long totalDamageTaken;
        private long trueDamageDone;
        private long trueDamageDoneToChampions;
        private long trueDamageTaken;
    }
}
