package com.lol.telemetry.metadata.entity;

import jakarta.persistence.*;
import lombok.*;

@Entity
@Table(name = "players")
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class Player {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    @Column(name = "summoner_name", nullable = false)
    private String summonerName;

    @Column(name = "real_name")
    private String realName;

    @Column(name = "role")
    private String role;

    @Column(name = "team_code")
    private String teamCode;

    @Column(name = "nationality")
    private String nationality;

    @Column(name = "active")
    private boolean active = true;
}
