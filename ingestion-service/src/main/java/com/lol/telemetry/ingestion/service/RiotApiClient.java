package com.lol.telemetry.ingestion.service;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.lol.telemetry.ingestion.model.MatchTimeline;
import io.github.resilience4j.ratelimiter.annotation.RateLimiter;
import io.github.resilience4j.retry.annotation.Retry;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.HttpHeaders;
import org.springframework.http.codec.json.Jackson2JsonDecoder;
import org.springframework.stereotype.Service;
import org.springframework.web.reactive.function.client.ExchangeStrategies;
import org.springframework.web.reactive.function.client.WebClient;

import java.util.ArrayList;
import java.util.List;

/**
 * Client for Riot Games API.
 * Fetches match IDs from a player's match history and downloads match timelines.
 * Applies rate limiting and retry policies via Resilience4j.
 */
@Service
@Slf4j
public class RiotApiClient {

    private final WebClient regionClient;
    private final WebClient continentClient;
    private final ObjectMapper objectMapper;

    @Value("${riot.api.key}")
    private String apiKey;

    public RiotApiClient(@Value("${riot.api.region-url}") String regionUrl,
                         @Value("${riot.api.base-url}") String baseUrl,
                         ObjectMapper objectMapper) {
        // Riot API timeline responses can be 700KB+, increase buffer to 10MB
        ExchangeStrategies strategies = ExchangeStrategies.builder()
                .codecs(cfg -> {
                    cfg.defaultCodecs().maxInMemorySize(10 * 1024 * 1024); // 10 MB
                    cfg.defaultCodecs().jackson2JsonDecoder(
                            new Jackson2JsonDecoder(objectMapper));
                })
                .build();

        this.regionClient = WebClient.builder()
                .baseUrl(regionUrl)
                .exchangeStrategies(strategies)
                .build();
        this.continentClient = WebClient.builder()
                .baseUrl(baseUrl)
                .exchangeStrategies(strategies)
                .build();
        this.objectMapper = objectMapper;
    }

    /**
     * Get summoner PUUID by summoner name and tag line.
     */
    @RateLimiter(name = "riotApi")
    @Retry(name = "riotApi")
    public String getPuuidByRiotId(String gameName, String tagLine) {
        log.info("Fetching PUUID for {}#{}", gameName, tagLine);

        JsonNode response = continentClient.get()
                .uri("/riot/account/v1/accounts/by-riot-id/{gameName}/{tagLine}", gameName, tagLine)
                .header(HttpHeaders.ACCEPT, "application/json")
                .header("X-Riot-Token", apiKey)
                .retrieve()
                .bodyToMono(JsonNode.class)
                .block();

        String puuid = response != null ? response.get("puuid").asText() : null;
        log.info("PUUID for {}#{}: {}", gameName, tagLine, puuid);
        return puuid;
    }

    /**
     * Get recent match IDs for a player.
     *
     * @param puuid the player's PUUID
     * @param count number of match IDs to retrieve (max 100)
     * @param queue optional Riot queue ID (420=Ranked Solo, 440=Ranked Flex, null=all)
     */
    @RateLimiter(name = "riotApi")
    @Retry(name = "riotApi")
    public List<String> getMatchIds(String puuid, int count, Integer queue) {
        log.info("Fetching {} recent match IDs for PUUID: {} (queue={})", count, puuid, queue);

        String[] matchIds = continentClient.get()
                .uri(uriBuilder -> {
                    var builder = uriBuilder
                            .path("/lol/match/v5/matches/by-puuid/{puuid}/ids")
                            .queryParam("count", count);
                    if (queue != null) {
                        builder.queryParam("queue", queue);
                    }
                    return builder.build(puuid);
                })
                .header(HttpHeaders.ACCEPT, "application/json")
                .header("X-Riot-Token", apiKey)
                .retrieve()
                .bodyToMono(String[].class)
                .block();

        List<String> ids = matchIds != null ? List.of(matchIds) : new ArrayList<>();
        log.info("Found {} match IDs", ids.size());
        return ids;
    }

    /** Convenience overload — fetch all queue types. */
    public List<String> getMatchIds(String puuid, int count) {
        return getMatchIds(puuid, count, null);
    }

    /**
     * Get match timeline data from Riot API.
     */
    @RateLimiter(name = "riotApi")
    @Retry(name = "riotApi")
    public MatchTimeline getMatchTimeline(String matchId) {
        log.info("Fetching match timeline for matchId: {}", matchId);

        MatchTimeline timeline = continentClient.get()
                .uri("/lol/match/v5/matches/{matchId}/timeline", matchId)
                .header(HttpHeaders.ACCEPT, "application/json")
                .header("X-Riot-Token", apiKey)
                .retrieve()
                .bodyToMono(MatchTimeline.class)
                .block();

        if (timeline != null && timeline.getInfo() != null) {
            log.info("Successfully fetched timeline for {}: {} frames",
                    matchId, timeline.getInfo().getFrames().size());
        }

        return timeline;
    }

    /**
     * Fetch match timelines for a player's recent games.
     */
    public List<MatchTimeline> fetchPlayerMatchTimelines(String gameName, String tagLine, int matchCount) {
        String puuid = getPuuidByRiotId(gameName, tagLine);
        List<String> matchIds = getMatchIds(puuid, matchCount);

        List<MatchTimeline> timelines = new ArrayList<>();
        for (String matchId : matchIds) {
            try {
                MatchTimeline timeline = getMatchTimeline(matchId);
                if (timeline != null) {
                    timelines.add(timeline);
                }
            } catch (Exception e) {
                log.error("Failed to fetch timeline for match {}: {}", matchId, e.getMessage());
            }
        }

        log.info("Fetched {}/{} timelines for {}#{}", timelines.size(), matchIds.size(), gameName, tagLine);
        return timelines;
    }
}
