package com.lol.telemetry.metadata.controller;

import com.lol.telemetry.metadata.entity.Match;
import com.lol.telemetry.metadata.entity.Player;
import com.lol.telemetry.metadata.entity.Team;
import com.lol.telemetry.metadata.repository.MatchRepository;
import com.lol.telemetry.metadata.repository.PlayerRepository;
import com.lol.telemetry.metadata.repository.TeamRepository;
import lombok.RequiredArgsConstructor;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.util.List;

@RestController
@RequestMapping("/api/v1/metadata")
@RequiredArgsConstructor
public class MetadataController {

    private final MatchRepository matchRepository;
    private final TeamRepository teamRepository;
    private final PlayerRepository playerRepository;

    // ==================== Matches ====================
    @GetMapping("/matches")
    public List<Match> getAllMatches() {
        return matchRepository.findAll();
    }

    @GetMapping("/matches/{matchId}")
    public ResponseEntity<Match> getMatch(@PathVariable String matchId) {
        return matchRepository.findById(matchId)
                .map(ResponseEntity::ok)
                .orElse(ResponseEntity.notFound().build());
    }

    @PostMapping("/matches")
    public Match createMatch(@RequestBody Match match) {
        return matchRepository.save(match);
    }

    @GetMapping("/matches/tournament/{tournament}")
    public List<Match> getMatchesByTournament(@PathVariable String tournament) {
        return matchRepository.findByTournamentOrderByMatchDateDesc(tournament);
    }

    // ==================== Teams ====================
    @GetMapping("/teams")
    public List<Team> getAllTeams() {
        return teamRepository.findAll();
    }

    @PostMapping("/teams")
    public Team createTeam(@RequestBody Team team) {
        return teamRepository.save(team);
    }

    // ==================== Players ====================
    @GetMapping("/players")
    public List<Player> getAllPlayers() {
        return playerRepository.findAll();
    }

    @GetMapping("/players/team/{teamCode}")
    public List<Player> getPlayersByTeam(@PathVariable String teamCode) {
        return playerRepository.findByTeamCode(teamCode);
    }

    @PostMapping("/players")
    public Player createPlayer(@RequestBody Player player) {
        return playerRepository.save(player);
    }
}
