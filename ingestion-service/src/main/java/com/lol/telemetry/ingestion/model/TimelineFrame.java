package com.lol.telemetry.ingestion.model;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.util.List;
import java.util.Map;

/**
 * Represents a single frame (snapshot) in the match timeline.
 * Each frame contains participant data and events that occurred since the last frame.
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
@JsonIgnoreProperties(ignoreUnknown = true)
public class TimelineFrame {

    /** In-game timestamp in milliseconds */
    private long timestamp;

    /** Map of participantId (as String) to their frame data */
    private Map<String, ParticipantFrame> participantFrames;

    /** List of events that occurred during this frame interval */
    private List<MatchEvent> events;
}
