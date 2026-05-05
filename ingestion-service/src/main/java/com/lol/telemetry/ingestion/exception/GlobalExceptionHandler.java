package com.lol.telemetry.ingestion.exception;

import com.lol.telemetry.ingestion.dto.ApiResponse;
import lombok.extern.slf4j.Slf4j;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.MethodArgumentNotValidException;
import org.springframework.web.bind.annotation.ControllerAdvice;
import org.springframework.web.bind.annotation.ExceptionHandler;

@ControllerAdvice
@Slf4j
public class GlobalExceptionHandler {

    @ExceptionHandler(AppException.class)
    ResponseEntity<ApiResponse<Object>> handleAppException(AppException ex) {
        ErrorCode errorCode = ex.getErrorCode();
        return ResponseEntity.status(errorCode.getStatusCode())
                .body(ApiResponse.builder()
                        .code(errorCode.getCode())
                        .message(errorCode.getMessage())
                        .build());
    }

    @ExceptionHandler(MethodArgumentNotValidException.class)
    ResponseEntity<ApiResponse<Object>> handleValidation(MethodArgumentNotValidException ex) {
        return ResponseEntity.badRequest()
                .body(ApiResponse.builder()
                        .code(ErrorCode.INVALID_REQUEST.getCode())
                        .message(ErrorCode.INVALID_REQUEST.getMessage())
                        .build());
    }

    @ExceptionHandler(RuntimeException.class)
    ResponseEntity<ApiResponse<Object>> handleRuntime(RuntimeException ex) {
        log.error("Uncategorized exception: ", ex);
        return ResponseEntity.internalServerError()
                .body(ApiResponse.builder()
                        .code(ErrorCode.UNCATEGORIZED.getCode())
                        .message(ErrorCode.UNCATEGORIZED.getMessage())
                        .build());
    }
}
