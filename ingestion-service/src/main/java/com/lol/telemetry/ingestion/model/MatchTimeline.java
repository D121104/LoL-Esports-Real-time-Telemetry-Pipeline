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
public class MatchTimeline {

    private TimelineMetadata metadata;
    private TimelineInfo info;

    @Data
    @Builder
    @NoArgsConstructor
    @AllArgsConstructor
    @JsonIgnoreProperties(ignoreUnknown = true)
    public static class TimelineMetadata {
        private String matchId;
        private String dataVersion;
        private List<String> participants;
    }

    @Data
    @Builder
    @NoArgsConstructor
    @AllArgsConstructor
    @JsonIgnoreProperties(ignoreUnknown = true)
    public static class TimelineInfo {
        private long frameInterval;
        private String endOfGameResult;
        private List<TimelineFrame> frames;
        private List<Participant> participants;
    }

    /**
     * Maps participantId to PUUID.
     * participantId 1-5 = Blue team, 6-10 = Red team.
     */
    @Data
    @Builder
    @NoArgsConstructor
    @AllArgsConstructor
    @JsonIgnoreProperties(ignoreUnknown = true)
    public static class Participant {
        private int participantId;
        private String puuid;
    }
}
