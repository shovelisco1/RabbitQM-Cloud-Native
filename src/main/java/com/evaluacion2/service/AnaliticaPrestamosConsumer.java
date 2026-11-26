package com.evaluacion2.service;

import com.evaluacion2.dto.PrestamoEventoDTO;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

/**
 * Consumer group "biblioteca-analitica": recibe todos los eventos de préstamo
 * (en paralelo a los grupos de notificaciones y auditoría de libros-service)
 * y delega el cálculo de métricas a AnaliticaPrestamosService.
 */
@Component
public class AnaliticaPrestamosConsumer {

    private static final Logger log = LoggerFactory.getLogger(AnaliticaPrestamosConsumer.class);

    public static final String TOPICO = "libros.prestamos";
    public static final String GRUPO = "biblioteca-analitica";

    private final AnaliticaPrestamosService analitica;

    public AnaliticaPrestamosConsumer(AnaliticaPrestamosService analitica) {
        this.analitica = analitica;
    }

    @KafkaListener(
            id = "analitica-prestamos",
            topics = TOPICO,
            groupId = GRUPO,
            containerFactory = "analiticaListenerFactory",
            concurrency = "${app.kafka.analitica.concurrencia:3}")
    public void consumir(PrestamoEventoDTO evento) {
        if (evento == null || !evento.esValido()) {
            throw new IllegalArgumentException("Evento de préstamo inválido: " + evento);
        }
        log.debug("Analítica: evento {} {}", evento.tipo(), evento.eventId());
        analitica.procesar(evento);
    }
}
