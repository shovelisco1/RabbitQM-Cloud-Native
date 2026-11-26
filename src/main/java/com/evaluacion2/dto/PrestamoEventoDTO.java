package com.evaluacion2.dto;

import java.time.Instant;

/**
 * Evento de préstamo/devolución leído desde el tópico libros.prestamos.
 * Mismo contrato JSON que publica el microservicio libros-service.
 */
public record PrestamoEventoDTO(
        String eventId,
        String tipo,
        Long libroId,
        String titulo,
        String usuario,
        Instant fecha) {

    public boolean esValido() {
        return eventId != null && !eventId.isBlank()
                && ("PRESTAMO".equals(tipo) || "DEVOLUCION".equals(tipo))
                && libroId != null && libroId > 0
                && titulo != null && !titulo.isBlank();
    }
}
