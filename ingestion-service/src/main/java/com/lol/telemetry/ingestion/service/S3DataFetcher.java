package com.lol.telemetry.ingestion.service;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.lol.telemetry.ingestion.model.MatchTimeline;
import io.github.resilience4j.retry.annotation.Retry;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;
import software.amazon.awssdk.core.ResponseInputStream;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.*;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;

/**
 * Fetches match timeline JSON from S3.
 * Supports both standard Riot API format and Riot Developer Portal wrapper format (data.data.*).
 */
@Service
@Slf4j
@RequiredArgsConstructor
public class S3DataFetcher {

    private final S3Client s3Client;
    private final ObjectMapper objectMapper;

    @Value("${aws.s3.bucket}")
    private String bucketName;

    @Retry(name = "s3Fetch")
    public List<String> listMatchFiles(String prefix) {
        log.info("Listing match files from s3://{}/{}", bucketName, prefix);
        List<String> keys = new ArrayList<>();
        ListObjectsV2Request request = ListObjectsV2Request.builder().bucket(bucketName).prefix(prefix).build();
        for (S3Object obj : s3Client.listObjectsV2(request).contents()) {
            if (obj.key().endsWith(".json")) keys.add(obj.key());
        }
        log.info("Found {} match files", keys.size());
        return keys;
    }

    @Retry(name = "s3Fetch")
    public MatchTimeline fetchMatchTimeline(String key) {
        log.info("Fetching s3://{}/{}", bucketName, key);
        try {
            GetObjectRequest request = GetObjectRequest.builder().bucket(bucketName).key(key).build();
            ResponseInputStream<GetObjectResponse> response = s3Client.getObject(request);

            JsonNode root = objectMapper.readTree(response);
            JsonNode timelineNode = extractTimelineNode(root, key);
            MatchTimeline timeline = objectMapper.treeToValue(timelineNode, MatchTimeline.class);

            if (timeline == null || timeline.getMetadata() == null || timeline.getInfo() == null) {
                throw new RuntimeException("Parsed timeline missing metadata or info");
            }
            log.info("Parsed timeline: matchId={}, frames={}", timeline.getMetadata().getMatchId(), timeline.getInfo().getFrames().size());
            return timeline;
        } catch (IOException e) {
            throw new RuntimeException("Failed to parse timeline: " + key, e);
        }
    }

    /**
     * Detects format and returns the node containing {metadata, info}.
     * Standard format: root = {metadata, info}
     * Wrapper format:  root = {data: {data: {metadata, info}}}
     */
    private JsonNode extractTimelineNode(JsonNode root, String key) {
        if (root.has("metadata") && root.has("info")) {
            return root;
        }
        if (root.has("data") && root.get("data").has("data")) {
            JsonNode inner = root.get("data").get("data");
            if (inner.has("metadata") && inner.has("info")) {
                log.info("Wrapper format detected for key: {}", key);
                return inner;
            }
        }
        log.warn("Unknown format for key: {}, attempting root parse", key);
        return root;
    }

    public List<MatchTimeline> fetchAllTimelines(String prefix) {
        List<MatchTimeline> timelines = new ArrayList<>();
        for (String key : listMatchFiles(prefix)) {
            try {
                timelines.add(fetchMatchTimeline(key));
            } catch (Exception e) {
                log.error("Skipping {}: {}", key, e.getMessage());
            }
        }
        return timelines;
    }
}
