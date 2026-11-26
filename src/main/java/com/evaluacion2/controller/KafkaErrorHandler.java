package com.evaluacion2.controller;

import com.evaluacion2.service.KafkaAdminService.KafkaNoDisponibleException;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.errors.*;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.MethodArgumentNotValidException;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;

import java.util.Map;
import java.util.stream.Collectors;

/** Traduce los errores de Kafka a respuestas HTTP claras para el administrador. */
@RestControllerAdvice(assignableTypes = {KafkaAdminController.class, AnaliticaController.class})
public class KafkaErrorHandler {

    private static final Logger log = LoggerFactory.getLogger(KafkaErrorHandler.class);

    @ExceptionHandler({TopicExistsException.class, GroupNotEmptyException.class,
            UnknownMemberIdException.class})
    public ResponseEntity<Map<String, String>> conflicto(Exception e) {
        return error(HttpStatus.CONFLICT, e);
    }

    @ExceptionHandler({UnknownTopicOrPartitionException.class, GroupIdNotFoundException.class})
    public ResponseEntity<Map<String, String>> noEncontrado(Exception e) {
        return error(HttpStatus.NOT_FOUND, e);
    }

    @ExceptionHandler({InvalidReplicationFactorException.class, InvalidPartitionsException.class,
            InvalidConfigurationException.class, InvalidTopicException.class,
            PolicyViolationException.class, InvalidRequestException.class,
            IllegalArgumentException.class})
    public ResponseEntity<Map<String, String>> peticionInvalida(Exception e) {
        return error(HttpStatus.BAD_REQUEST, e);
    }

    @ExceptionHandler(MethodArgumentNotValidException.class)
    public ResponseEntity<Map<String, String>> validacion(MethodArgumentNotValidException e) {
        String detalle = e.getBindingResult().getFieldErrors().stream()
                .map(f -> f.getField() + ": " + f.getDefaultMessage())
                .collect(Collectors.joining(", "));
        return ResponseEntity.badRequest().body(Map.of("error", detalle));
    }

    @ExceptionHandler({KafkaNoDisponibleException.class, TimeoutException.class})
    public ResponseEntity<Map<String, String>> noDisponible(Exception e) {
        return error(HttpStatus.SERVICE_UNAVAILABLE, e);
    }

    @ExceptionHandler(KafkaException.class)
    public ResponseEntity<Map<String, String>> otroErrorKafka(KafkaException e) {
        log.error("Error de Kafka no controlado", e);
        return error(HttpStatus.BAD_GATEWAY, e);
    }

    private static ResponseEntity<Map<String, String>> error(HttpStatus status, Exception e) {
        return ResponseEntity.status(status).body(Map.of(
                "error", e.getClass().getSimpleName(),
                "mensaje", String.valueOf(e.getMessage())));
    }
}
