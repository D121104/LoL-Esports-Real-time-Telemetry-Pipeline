package com.lol.telemetry.metadata.repository;

import com.lol.telemetry.metadata.entity.Match;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.stereotype.Repository;

import java.util.List;

@Repository
public interface MatchRepository extends JpaRepository<Match, String> {
    List<Match> findByTournamentOrderByMatchDateDesc(String tournament);
    List<Match> findBySeason(String season);
    List<Match> findByBlueTeamOrRedTeam(String blueTeam, String redTeam);
}
