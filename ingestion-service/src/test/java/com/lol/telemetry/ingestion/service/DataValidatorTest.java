package com.lol.telemetry.ingestion.service;

import com.lol.telemetry.ingestion.model.MatchEvent;
import com.lol.telemetry.ingestion.model.ParticipantFrame;
import com.lol.telemetry.ingestion.model.TimelineFrame;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Unit tests for DataValidator.
 * Tests validation rules, data cleansing, and edge cases.
 */
class DataValidatorTest {

    private DataValidator validator;

    @BeforeEach
    void setUp() {
        validator = new DataValidator();
    }

    // ==========================================
    // Frame Validation Tests
    // ==========================================
    @Nested
    @DisplayName("Frame Validation")
    class FrameValidationTests {

        @Test
        @DisplayName("TC-V001: Valid frame should pass validation")
        void validFrameShouldPass() {
            TimelineFrame frame = createValidFrame(60000);
            assertTrue(validator.validateFrame(frame));
        }

        @Test
        @DisplayName("TC-V002: Null frame should fail validation")
        void nullFrameShouldFail() {
            assertFalse(validator.validateFrame(null));
        }

        @Test
        @DisplayName("TC-V003: Frame with negative timestamp should fail")
        void negativeTimestampShouldFail() {
            TimelineFrame frame = createValidFrame(-1000);
            assertFalse(validator.validateFrame(frame));
        }

        @Test
        @DisplayName("TC-V004: Frame with no participants should fail")
        void emptyParticipantsShouldFail() {
            TimelineFrame frame = TimelineFrame.builder()
                    .timestamp(60000)
                    .participantFrames(new HashMap<>())
                    .events(new ArrayList<>())
                    .build();
            assertFalse(validator.validateFrame(frame));
        }
    }

    // ==========================================
    // Participant Validation Tests
    // ==========================================
    @Nested
    @DisplayName("Participant Frame Validation")
    class ParticipantValidationTests {

        @Test
        @DisplayName("TC-V010: Valid participant frame should pass")
        void validParticipantShouldPass() {
            ParticipantFrame pf = createParticipantFrame(1, 1500, 3, 100);
            assertTrue(validator.validateParticipantFrame(pf, 60000));
        }

        @Test
        @DisplayName("TC-V011: Negative gold should fail")
        void negativeGoldShouldFail() {
            ParticipantFrame pf = createParticipantFrame(1, -100, 3, 100);
            assertFalse(validator.validateParticipantFrame(pf, 60000));
        }

        @Test
        @DisplayName("TC-V012: Invalid level (0 or >18) should fail")
        void invalidLevelShouldFail() {
            ParticipantFrame pf1 = createParticipantFrame(1, 1500, 0, 100);
            ParticipantFrame pf2 = createParticipantFrame(1, 1500, 19, 100);
            assertFalse(validator.validateParticipantFrame(pf1, 60000));
            assertFalse(validator.validateParticipantFrame(pf2, 60000));
        }

        @Test
        @DisplayName("TC-V013: Invalid team ID should fail")
        void invalidTeamIdShouldFail() {
            ParticipantFrame pf = createParticipantFrame(1, 1500, 3, 300);
            assertFalse(validator.validateParticipantFrame(pf, 60000));
        }

        @Test
        @DisplayName("TC-V014: Invalid participant ID should fail")
        void invalidParticipantIdShouldFail() {
            ParticipantFrame pf = createParticipantFrame(0, 1500, 3, 100);
            assertFalse(validator.validateParticipantFrame(pf, 60000));
        }
    }

    // ==========================================
    // Event Validation Tests
    // ==========================================
    @Nested
    @DisplayName("Event Validation")
    class EventValidationTests {

        @Test
        @DisplayName("TC-V020: Valid kill event should pass")
        void validKillEventShouldPass() {
            MatchEvent event = MatchEvent.builder()
                    .type("CHAMPION_KILL")
                    .timestamp(85200)
                    .killerId(2)
                    .victimId(7)
                    .assistingParticipantIds(List.of(1, 3))
                    .bounty(300)
                    .build();
            assertTrue(validator.validateEvent(event));
        }

        @Test
        @DisplayName("TC-V021: Kill event with self-kill should fail")
        void selfKillShouldFail() {
            MatchEvent event = MatchEvent.builder()
                    .type("CHAMPION_KILL")
                    .timestamp(85200)
                    .killerId(3)
                    .victimId(3)
                    .build();
            assertFalse(validator.validateEvent(event));
        }

        @Test
        @DisplayName("TC-V022: Null event type should fail")
        void nullEventTypeShouldFail() {
            MatchEvent event = MatchEvent.builder()
                    .timestamp(85200)
                    .build();
            assertFalse(validator.validateEvent(event));
        }

        @Test
        @DisplayName("TC-V023: Monster kill without monster type should fail")
        void monsterKillWithoutTypeShouldFail() {
            MatchEvent event = MatchEvent.builder()
                    .type("ELITE_MONSTER_KILL")
                    .timestamp(105000)
                    .killerId(2)
                    .build();
            assertFalse(validator.validateEvent(event));
        }

        @Test
        @DisplayName("TC-V024: Execution (killerId=0) should pass")
        void executionShouldPass() {
            MatchEvent event = MatchEvent.builder()
                    .type("CHAMPION_KILL")
                    .timestamp(85200)
                    .killerId(0)
                    .victimId(3)
                    .build();
            assertTrue(validator.validateEvent(event));
        }
    }

    // ==========================================
    // Data Cleansing Tests
    // ==========================================
    @Nested
    @DisplayName("Data Cleansing")
    class DataCleansingTests {

        @Test
        @DisplayName("TC-V030: Should remove duplicate events")
        void shouldRemoveDuplicates() {
            List<MatchEvent> events = new ArrayList<>();
            events.add(MatchEvent.builder().type("CHAMPION_KILL").timestamp(85200).killerId(2).victimId(7).build());
            events.add(MatchEvent.builder().type("CHAMPION_KILL").timestamp(85200).killerId(2).victimId(7).build());
            events.add(MatchEvent.builder().type("WARD_PLACED").timestamp(15000).build());

            List<MatchEvent> cleaned = validator.cleanseEvents(events);
            assertEquals(2, cleaned.size());
        }

        @Test
        @DisplayName("TC-V031: Empty event list should return empty")
        void emptyListShouldReturnEmpty() {
            List<MatchEvent> cleaned = validator.cleanseEvents(new ArrayList<>());
            assertTrue(cleaned.isEmpty());
        }

        @Test
        @DisplayName("TC-V032: Null event list should return empty")
        void nullListShouldReturnEmpty() {
            List<MatchEvent> cleaned = validator.cleanseEvents(null);
            assertTrue(cleaned.isEmpty());
        }
    }

    // ==========================================
    // Timestamp Ordering Tests
    // ==========================================
    @Nested
    @DisplayName("Timestamp Ordering")
    class TimestampOrderingTests {

        @Test
        @DisplayName("TC-V040: Correct ordering should pass")
        void correctOrderingShouldPass() {
            List<TimelineFrame> frames = List.of(
                    createValidFrame(0),
                    createValidFrame(60000),
                    createValidFrame(120000)
            );
            assertTrue(validator.validateTimestampOrdering(frames));
        }

        @Test
        @DisplayName("TC-V041: Out-of-order timestamps should fail")
        void outOfOrderShouldFail() {
            List<TimelineFrame> frames = List.of(
                    createValidFrame(0),
                    createValidFrame(120000),
                    createValidFrame(60000)
            );
            assertFalse(validator.validateTimestampOrdering(frames));
        }
    }

    // ==========================================
    // Helper Methods
    // ==========================================
    private TimelineFrame createValidFrame(long timestamp) {
        Map<String, ParticipantFrame> participants = new HashMap<>();
        for (int i = 1; i <= 10; i++) {
            int teamId = i <= 5 ? 100 : 200;
            participants.put(String.valueOf(i), createParticipantFrame(i, 500 + i * 100, 3, teamId));
        }
        return TimelineFrame.builder()
                .timestamp(timestamp)
                .participantFrames(participants)
                .events(new ArrayList<>())
                .build();
    }

    private ParticipantFrame createParticipantFrame(int id, long gold, int level, int teamId) {
        return ParticipantFrame.builder()
                .participantId(id)
                .totalGold(gold)
                .currentGold(gold / 2)
                .level(level)
                .xp(level * 200L)
                .minionsKilled(10)
                .jungleMinionsKilled(0)
                .teamId(teamId)
                .position(ParticipantFrame.Position.builder().x(1000).y(1000).build())
                .build();
    }
}
