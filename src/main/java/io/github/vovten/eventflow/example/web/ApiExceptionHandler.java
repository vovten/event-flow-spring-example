package io.github.vovten.eventflow.example.web;

import io.github.vovten.eventflow.serialization.EventSerializationException;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;

import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Maps fixture API client errors to 4xx responses instead of generic 500s.
 */
@RestControllerAdvice
public class ApiExceptionHandler {

    @ExceptionHandler(IllegalArgumentException.class)
    public ResponseEntity<Map<String, Object>> badRequest(IllegalArgumentException error) {
        return response(HttpStatus.BAD_REQUEST, "bad_request", error.getMessage());
    }

    @ExceptionHandler(EventSerializationException.class)
    public ResponseEntity<Map<String, Object>> serializationError(EventSerializationException error) {
        return response(HttpStatus.BAD_REQUEST, "serialization_error", error.getMessage());
    }

    @ExceptionHandler(DeliveryFailedException.class)
    public ResponseEntity<Map<String, Object>> deliveryFailed(DeliveryFailedException error) {
        HttpStatus status = error.isPartial()
                ? HttpStatus.BAD_GATEWAY
                : HttpStatus.SERVICE_UNAVAILABLE;
        return response(status, error.isPartial() ? "partial_delivery" : "delivery_failed",
                error.getMessage());
    }

    private static ResponseEntity<Map<String, Object>> response(HttpStatus status,
                                                                String code,
                                                                String message) {
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("error", code);
        body.put("message", message == null ? "" : message);
        return ResponseEntity.status(status).body(body);
    }
}
