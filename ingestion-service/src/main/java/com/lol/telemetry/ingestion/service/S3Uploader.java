package com.lol.telemetry.ingestion.service;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.lol.telemetry.ingestion.model.MatchTimeline;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;
import software.amazon.awssdk.core.sync.RequestBody;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.PutObjectRequest;
import software.amazon.awssdk.services.s3.model.PutObjectResponse;

import java.time.Year;

/**
 * Uploads match timeline JSON files to S3 (LocalStack or real AWS).
 *
 * <p>Files are stored under the standard path:
 * {@code s3://<bucket>/raw/lck/<year>/match_timeline_<matchId>.json}
 */
@Service
@Slf4j
@RequiredArgsConstructor
public class S3Uploader {

    private final S3Client s3Client;
    private final ObjectMapper objectMapper;

    @Value("${aws.s3.bucket}")
    private String bucketName;

    /**
     * Serialize and upload a MatchTimeline to S3.
     *
     * @param timeline the timeline object to upload
     * @param year     4-digit year used in the S3 path (e.g. "2024")
     * @return the S3 key where the file was stored
     */
    public String uploadTimeline(MatchTimeline timeline, String year) {
        String matchId = timeline.getMetadata().getMatchId();
        String s3Key = buildS3Key(matchId, year);

        try {
            byte[] jsonBytes = objectMapper.writeValueAsBytes(timeline);

            PutObjectRequest request = PutObjectRequest.builder()
                    .bucket(bucketName)
                    .key(s3Key)
                    .contentType("application/json")
                    .contentLength((long) jsonBytes.length)
                    .build();

            PutObjectResponse response = s3Client.putObject(request, RequestBody.fromBytes(jsonBytes));

            log.info("Uploaded timeline for match={} to s3://{}/{} (eTag={})",
                    matchId, bucketName, s3Key, response.eTag());

            return s3Key;

        } catch (Exception e) {
            log.error("Failed to upload timeline for match={} to S3: {}", matchId, e.getMessage(), e);
            throw new RuntimeException("S3 upload failed for match: " + matchId, e);
        }
    }

    /**
     * Upload with current year derived automatically.
     */
    public String uploadTimeline(MatchTimeline timeline) {
        return uploadTimeline(timeline, String.valueOf(Year.now().getValue()));
    }

    /**
     * Build the canonical S3 key for a match timeline.
     */
    public String buildS3Key(String matchId, String year) {
        return String.format("raw/lck/%s/match_timeline_%s.json", year, matchId);
    }
}
