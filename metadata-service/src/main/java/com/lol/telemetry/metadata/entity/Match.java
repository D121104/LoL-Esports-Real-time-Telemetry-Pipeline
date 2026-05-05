package com.lol.telemetry.metadata.entity;

import jakarta.persistence.*;
import lombok.*;
import java.time.LocalDateTime;

@Entity
@Table(name = "matches")
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class Match {

    @Id
    @Column(name = "match_id", nullable = false, unique = true)
    private String matchId;

    @Column(name = "tournament")
    private String tournament;

    @Column(name = "blue_team")
    private String blueTeam;

    @Column(name = "red_team")
    private String redTeam;

    @Column(name = "match_date")
    private LocalDateTime matchDate;

    @Column(name = "patch_version")
    private String patchVersion;

    @Column(name = "winner")
    private String winner;

    @Column(name = "game_duration_sec")
    private Integer gameDurationSec;

    @Column(name = "season")
    private String season;

    @Column(name = "created_at")
    private LocalDateTime createdAt;

    @PrePersist
    protected void onCreate() {
        createdAt = LocalDateTime.now();
    }
}
