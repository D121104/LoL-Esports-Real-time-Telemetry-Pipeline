package com.lol.telemetry.ingestion.service;

import com.lol.telemetry.ingestion.model.MatchEvent;
import com.lol.telemetry.ingestion.model.ParticipantFrame;
import com.lol.telemetry.ingestion.model.TimelineFrame;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;

import java.util.*;

/**
 * Validates and cleanses timeline data before publishing to Kafka.
 *
 * teamId does NOT exist in Riot API participantFrames — never validate it.
 * Use participantId: 1-5 = Blue, 6-10 = Red.
 */
@Service
@Slf4j
public class DataValidator {

    public boolean validateFrame(TimelineFrame frame) {
        if (frame == null) {
            log.warn("Null frame encountered");
            return false;
        }
        if (frame.getTimestamp() < 0) {
            log.warn("Invalid negative timestamp: {}", frame.getTimestamp());
            return false;
        }
        if (frame.getParticipantFrames() == null || frame.getParticipantFrames().isEmpty()) {
            log.warn("Frame at timestamp {} has no participant data", frame.getTimestamp());
            return false;
        }
        for (Map.Entry<String, ParticipantFrame> entry : frame.getParticipantFrames().entrySet()) {
            if (!validateParticipantFrame(entry.getValue(), frame.getTimestamp())) return false;
        }
        return true;
    }

    public boolean validateParticipantFrame(ParticipantFrame pf, long frameTimestamp) {
        if (pf == null) {
            log.warn("Null participant frame at timestamp {}", frameTimestamp);
            return false;
        }
        if (pf.getParticipantId() < 1 || pf.getParticipantId() > 10) {
            log.warn("Invalid participant ID: {} at timestamp {}", pf.getParticipantId(), frameTimestamp);
            return false;
        }
        if (pf.getTotalGold() < 0) {
            log.warn("Negative total gold ({}) for participant {} at timestamp {}", pf.getTotalGold(), pf.getParticipantId(), frameTimestamp);
            return false;
        }
        if (pf.getLevel() < 1 || pf.getLevel() > 18) {
            log.warn("Invalid level ({}) for participant {} at timestamp {}", pf.getLevel(), pf.getParticipantId(), frameTimestamp);
            return false;
        }
        return true;
    }

    public boolean validateEvent(MatchEvent event) {
        if (event == null || event.getType() == null || event.getType().isBlank()) return false;
        if (event.getTimestamp() < 0) return false;

        return switch (event.getType()) {
            case "CHAMPION_KILL"          -> validateKillEvent(event);
            case "CHAMPION_SPECIAL_KILL"  -> validateSpecialKillEvent(event);
            case "ELITE_MONSTER_KILL"     -> validateMonsterEvent(event);
            case "BUILDING_KILL"          -> validateBuildingEvent(event);
            case "TURRET_PLATE_DESTROYED" -> validateTurretPlateEvent(event);
            case "GAME_END"               -> validateGameEndEvent(event);
            default                       -> true;
        };
    }

    private boolean validateKillEvent(MatchEvent event) {
        if (event.getKillerId() == null || event.getVictimId() == null) return false;
        // killerId=0 is valid (execution), but non-zero killer cannot kill themselves
        if (event.getKillerId() != 0 && event.getKillerId().equals(event.getVictimId())) {
            log.warn("Self-kill at timestamp {}: participant {}", event.getTimestamp(), event.getKillerId());
            return false;
        }
        return true;
    }

    private boolean validateSpecialKillEvent(MatchEvent event) {
        return event.getKillType() != null && !event.getKillType().isBlank()
                && event.getKillerId() != null;
    }

    private boolean validateMonsterEvent(MatchEvent event) {
        return event.getMonsterType() != null && !event.getMonsterType().isBlank();
    }

    private boolean validateBuildingEvent(MatchEvent event) {
        return event.getBuildingType() != null && !event.getBuildingType().isBlank();
    }

    private boolean validateTurretPlateEvent(MatchEvent event) {
        return event.getTeamId() != null
                && event.getLaneType() != null && !event.getLaneType().isBlank();
    }

    private boolean validateGameEndEvent(MatchEvent event) {
        return event.getWinningTeam() != null;
    }

    /**
     * Removes duplicate events. Dedup key includes participantId + itemId to avoid
     * incorrectly deduplicating different players buying the same item at the same timestamp.
     */
    public List<MatchEvent> cleanseEvents(List<MatchEvent> events) {
        if (events == null || events.isEmpty()) return Collections.emptyList();

        Set<String> seen = new HashSet<>();
        List<MatchEvent> cleaned = new ArrayList<>();

        for (MatchEvent event : events) {
            String key = event.getTimestamp()
                    + "_" + event.getType()
                    + "_" + (event.getKillerId()      != null ? event.getKillerId()      : "")
                    + "_" + (event.getVictimId()      != null ? event.getVictimId()      : "")
                    + "_" + (event.getParticipantId() != null ? event.getParticipantId() : "")
                    + "_" + (event.getItemId()         != null ? event.getItemId()         : "")
                    + "_" + (event.getCreatorId()      != null ? event.getCreatorId()      : "");
            if (seen.add(key)) {
                cleaned.add(event);
            }
        }

        if (cleaned.size() < events.size()) {
            log.info("Removed {} duplicate events", events.size() - cleaned.size());
        }
        return cleaned;
    }

    public boolean validateTimestampOrdering(List<TimelineFrame> frames) {
        long prev = -1;
        for (TimelineFrame frame : frames) {
            if (frame.getTimestamp() < prev) {
                log.error("Timestamp ordering violation: {} follows {}", frame.getTimestamp(), prev);
                return false;
            }
            prev = frame.getTimestamp();
        }
        return true;
    }
}
