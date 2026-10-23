package com.evaluacion2.controller;

import com.evaluacion2.service.RabbitAdminService;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.util.Map;

@RestController
@RequestMapping("/api/admin")
public class RabbitAdminController {

    private final RabbitAdminService service;

    public RabbitAdminController(RabbitAdminService service) {
        this.service = service;
    }

    public record ColaRequest(
            String name,
            Boolean durable,
            Boolean exclusive,
            Boolean autoDelete) {
    }

    public record ExchangeRequest(
            String name,
            String type,
            Boolean durable,
            Boolean autoDelete) {
    }

    public record BindingRequest(
            String queue,
            String exchange,
            String routingKey) {
    }

    @PostMapping("/queues")
    public ResponseEntity<Map<String, String>> crearCola(
            @RequestBody ColaRequest request) {

        service.crearCola(
                request.name(),
                request.durable() == null || request.durable(),
                Boolean.TRUE.equals(request.exclusive()),
                Boolean.TRUE.equals(request.autoDelete())
        );

        return ResponseEntity.status(HttpStatus.CREATED)
                .body(Map.of(
                        "mensaje",
                        "Cola creada correctamente"
                ));
    }

    @DeleteMapping("/queues/{name}")
    public ResponseEntity<Map<String, String>> eliminarCola(
            @PathVariable String name) {

        service.eliminarCola(name);

        return ResponseEntity.ok(
                Map.of("mensaje", "Solicitud de eliminación de cola ejecutada")
        );
    }

    @PostMapping("/exchanges")
    public ResponseEntity<Map<String, String>> crearExchange(
            @RequestBody ExchangeRequest request) {

        service.crearExchange(
                request.name(),
                request.type(),
                request.durable() == null || request.durable(),
                Boolean.TRUE.equals(request.autoDelete())
        );

        return ResponseEntity.status(HttpStatus.CREATED)
                .body(Map.of(
                        "mensaje",
                        "Exchange creado correctamente"
                ));
    }

    @DeleteMapping("/exchanges/{name}")
    public ResponseEntity<Map<String, String>> eliminarExchange(
            @PathVariable String name) {

        service.eliminarExchange(name);

        return ResponseEntity.ok(
                Map.of("mensaje", "Solicitud de eliminación de exchange ejecutada")
        );
    }

    @PostMapping("/bindings")
    public ResponseEntity<Map<String, String>> crearBinding(
            @RequestBody BindingRequest request) {

        service.crearBinding(
                request.queue(),
                request.exchange(),
                request.routingKey()
        );

        return ResponseEntity.status(HttpStatus.CREATED)
                .body(Map.of(
                        "mensaje",
                        "Binding creado correctamente"
                ));
    }

    @DeleteMapping("/bindings")
    public ResponseEntity<Map<String, String>> eliminarBinding(
            @RequestParam String queue,
            @RequestParam String exchange,
            @RequestParam(defaultValue = "") String routingKey) {

        service.eliminarBinding(queue, exchange, routingKey);

        return ResponseEntity.ok(
                Map.of("mensaje", "Binding eliminado correctamente")
        );
    }

    @ExceptionHandler(IllegalArgumentException.class)
    public ResponseEntity<Map<String, String>> manejarEntradaInvalida(
            IllegalArgumentException exception) {

        return ResponseEntity.badRequest()
                .body(Map.of("error", exception.getMessage()));
    }
}