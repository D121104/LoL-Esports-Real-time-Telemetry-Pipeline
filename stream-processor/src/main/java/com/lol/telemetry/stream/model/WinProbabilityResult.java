package com.lol.telemetry.stream.model;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.io.Serializable;

/**
 * Win probability result emitted by the prediction model.
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class WinProbabilityResult implements Serializable {

    private String matchId;
    private long gameTimestamp;
    private double blueWinProbability;
    private double redWinProbability;

    // Feature values used for prediction
    private double goldDiffFeature;
    private double killDiffFeature;
    private double towerDiffFeature;
    private double dragonDiffFeature;
    private double baronDiffFeature;
    private double gameDurationMin;
    private String modelVersion;
}
