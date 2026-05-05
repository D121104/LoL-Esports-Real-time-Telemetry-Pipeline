package com.lol.telemetry.ingestion.exception;

import lombok.AllArgsConstructor;
import lombok.Getter;
import org.springframework.http.HttpStatus;

@Getter
@AllArgsConstructor
public enum ErrorCode {

    UNCATEGORIZED(9999, "Uncategorized error", HttpStatus.INTERNAL_SERVER_ERROR),
    INVALID_REQUEST(2001, "Invalid request parameters", HttpStatus.BAD_REQUEST),
    SIMULATION_ALREADY_RUNNING(2002, "A simulation is already running", HttpStatus.CONFLICT),
    TIMELINE_NOT_FOUND(2003, "No match timelines found in S3", HttpStatus.NOT_FOUND),
    MATCH_NOT_FOUND(2004, "Match timeline not found", HttpStatus.NOT_FOUND),
    S3_FETCH_FAILED(2005, "Failed to fetch data from S3", HttpStatus.SERVICE_UNAVAILABLE),
    RIOT_API_FAILED(2006, "Failed to fetch data from Riot API", HttpStatus.BAD_GATEWAY);

    private final int code;
    private final String message;
    private final HttpStatus statusCode;
}
