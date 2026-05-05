package com.lol.telemetry.stream.model;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.io.Serializable;
import java.time.Instant;

@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
@JsonIgnoreProperties(ignoreUnknown = true)
public class GoldDiffEvent implements Serializable {

    private String matchId;
    private long gameTimestamp;
    private int frameIndex;
    private long teamBlueGold;
    private long teamRedGold;
    private long goldDiff;
    private double goldDiffPercentage;
    private Instant eventTime;
    private long[] bluePlayerGold;
    private long[] redPlayerGold;
}
