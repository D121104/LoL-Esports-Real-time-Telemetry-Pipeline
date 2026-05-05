package com.lol.telemetry.ingestion.producer;

import com.lol.telemetry.ingestion.model.MatchEvent;
import com.lol.telemetry.ingestion.model.ParticipantFrame;
import com.lol.telemetry.ingestion.model.TimelineFrame;
import com.lol.telemetry.ingestion.model.dto.GoldUpdateEvent;
import com.lol.telemetry.ingestion.model.dto.KillEventDto;
import com.lol.telemetry.ingestion.model.dto.RawMatchEvent;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Component;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicLong;

@Component
@Slf4j
@RequiredArgsConstructor
public class KafkaEventProducer {

    private final KafkaTemplate<String, Object> kafkaTemplate;

    @Value("${kafka.topics.match-events}")
    private String matchEventsTopic;

    @Value("${kafka.topics.gold-updates}")
    private String goldUpdatesTopic;

    @Value("${kafka.topics.kill-events}")
    private String killEventsTopic;

    private final AtomicLong sentCount = new AtomicLong(0);

    /**
     * Riot API does NOT include teamId in participantFrames.
     * Convention: participantId 1-5 = Blue (100), 6-10 = Red (200).
     */
    private boolean isBlueTeam(int participantId) {
        return participantId >= 1 && participantId <= 5;
    }

    private String teamLabel(int participantId) {
        return isBlueTeam(participantId) ? "BLUE" : "RED";
    }

    public void sendGoldUpdate(String matchId, int frameIndex, TimelineFrame frame) {
        Map<String, ParticipantFrame> participants = frame.getParticipantFrames();

        long blueGold = 0, redGold = 0;
        long[] bluePlayerGold = new long[5];
        long[] redPlayerGold  = new long[5];

        for (Map.Entry<String, ParticipantFrame> entry : participants.entrySet()) {
            ParticipantFrame pf = entry.getValue();
            int pid = pf.getParticipantId();

            if (isBlueTeam(pid)) {
                blueGold += pf.getTotalGold();
                int idx = pid - 1;
                if (idx >= 0 && idx < 5) bluePlayerGold[idx] = pf.getTotalGold();
            } else {
                redGold += pf.getTotalGold();
                int idx = pid - 6;
                if (idx >= 0 && idx < 5) redPlayerGold[idx] = pf.getTotalGold();
            }
        }

        long goldDiff   = blueGold - redGold;
        double totalGold = blueGold + redGold;
        double goldDiffPct = totalGold > 0 ? (goldDiff / totalGold) * 100 : 0;

        GoldUpdateEvent event = GoldUpdateEvent.builder()
                .matchId(matchId)
                .gameTimestamp(frame.getTimestamp())
                .frameIndex(frameIndex)
                .teamBlueGold(blueGold)
                .teamRedGold(redGold)
                .goldDiff(goldDiff)
                .goldDiffPercentage(goldDiffPct)
                .bluePlayerGold(bluePlayerGold)
                .redPlayerGold(redPlayerGold)
                .eventTime(Instant.now())
                .build();

        send(goldUpdatesTopic, matchId, event);
        log.debug("Gold update: match={}, frame={}, blue={}, red={}, diff={}", matchId, frameIndex, blueGold, redGold, goldDiff);
    }

    public void sendKillEvent(String matchId, MatchEvent killEvent) {
        int killerId = killEvent.getKillerId() != null ? killEvent.getKillerId() : 0;
        int victimId = killEvent.getVictimId() != null ? killEvent.getVictimId() : 0;

        // killerId=0 means executed by minion/tower
        String killerTeam = killerId > 0 ? teamLabel(killerId) : "UNKNOWN";
        String victimTeam  = victimId > 0 ? teamLabel(victimId)  : "UNKNOWN";

        // Riot API CHAMPION_KILL events don't include killType — derive from context
        String killType = killEvent.getKillType();
        if (killType == null || killType.isEmpty()) {
            List<Integer> assists = killEvent.getAssistingParticipantIds();
            int streak = killEvent.getKillStreakLength() != null ? killEvent.getKillStreakLength() : 0;
            if (streak >= 5) {
                killType = "KILL_ACE";
            } else if (streak >= 4) {
                killType = "KILL_QUADRA";
            } else if (streak >= 3) {
                killType = "KILL_TRIPLE";
            } else if (streak >= 2) {
                killType = "KILL_DOUBLE";
            } else if (assists == null || assists.isEmpty()) {
                killType = "KILL_SOLO";
            } else {
                killType = "KILL_ASSIST";
            }
        }

        KillEventDto dto = KillEventDto.builder()
                .matchId(matchId)
                .gameTimestamp(killEvent.getTimestamp())
                .killerId(killerId)
                .victimId(victimId)
                .assistingParticipantIds(killEvent.getAssistingParticipantIds())
                .killerTeam(killerTeam)
                .victimTeam(victimTeam)
                .positionX(killEvent.getPosition() != null ? killEvent.getPosition().getX() : 0)
                .positionY(killEvent.getPosition() != null ? killEvent.getPosition().getY() : 0)
                .bountyGold(killEvent.getBounty() != null ? killEvent.getBounty() : 0)
                .killType(killType)
                .eventTime(Instant.now())
                .build();

        send(killEventsTopic, matchId, dto);
    }

    public void sendRawEvent(String matchId, int frameIndex, MatchEvent event) {
        RawMatchEvent dto = RawMatchEvent.builder()
                .matchId(matchId)
                .eventType(event.getType())
                .gameTimestamp(event.getTimestamp())
                .frameIndex(frameIndex)
                .killerId(event.getKillerId())
                .victimId(event.getVictimId())
                .assistingParticipantIds(event.getAssistingParticipantIds())
                .bountyGold(event.getBounty())
                .shutdownBounty(event.getShutdownBounty())
                .killStreakLength(event.getKillStreakLength())
                .killType(event.getKillType())
                .monsterType(event.getMonsterType())
                .monsterSubType(event.getMonsterSubType())
                .killerTeamId(event.getKillerTeamId())
                .buildingType(event.getBuildingType())
                .towerType(event.getTowerType())
                .laneType(event.getLaneType())
                .buildingTeamId(event.getTeamId())
                .participantId(event.getParticipantId())
                .itemId(event.getItemId())
                .afterId(event.getAfterId())
                .beforeId(event.getBeforeId())
                .goldGain(event.getGoldGain())
                .wardType(event.getWardType())
                .creatorId(event.getCreatorId())
                .level(event.getLevel())
                .skillSlot(event.getSkillSlot())
                .levelUpType(event.getLevelUpType())
                .gameId(event.getGameId())
                .winningTeam(event.getWinningTeam())
                .realTimestamp(event.getRealTimestamp())
                .actualStartTime(event.getActualStartTime())
                .positionX(event.getPosition() != null ? event.getPosition().getX() : null)
                .positionY(event.getPosition() != null ? event.getPosition().getY() : null)
                .eventTime(Instant.now())
                .build();

        send(matchEventsTopic, matchId, dto);
    }

    public void processFrame(String matchId, int frameIndex, TimelineFrame frame, List<MatchEvent> validEvents) {
        sendGoldUpdate(matchId, frameIndex, frame);

        for (MatchEvent event : validEvents) {
            sendRawEvent(matchId, frameIndex, event);
            if ("CHAMPION_KILL".equals(event.getType())) {
                sendKillEvent(matchId, event);
            }
        }
    }

    private void send(String topic, String key, Object value) {
        CompletableFuture<SendResult<String, Object>> future = kafkaTemplate.send(topic, key, value);
        future.whenComplete((result, ex) -> {
            if (ex != null) {
                log.error("Failed to send to topic {}: {}", topic, ex.getMessage());
            } else {
                long count = sentCount.incrementAndGet();
                if (count % 1000 == 0) {
                    log.info("Total Kafka messages sent: {}", count);
                }
            }
        });
    }

    public long getSentCount() {
        return sentCount.get();
    }
}
