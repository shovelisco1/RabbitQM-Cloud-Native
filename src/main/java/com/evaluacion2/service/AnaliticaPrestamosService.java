package com.evaluacion2.service;

import com.evaluacion2.dto.PrestamoEventoDTO;
import org.springframework.stereotype.Service;

import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;

/**
 * Métricas en tiempo real calculadas sobre el stream de préstamos:
 * totales por tipo, préstamos activos, libros más prestados y usuarios más activos.
 */
@Service
public class AnaliticaPrestamosService {

    private final AtomicLong prestamos = new AtomicLong();
    private final AtomicLong devoluciones = new AtomicLong();
    private final Map<String, AtomicLong> porLibro = new ConcurrentHashMap<>();
    private final Map<String, AtomicLong> porUsuario = new ConcurrentHashMap<>();
    private final Set<String> procesados = ConcurrentHashMap.newKeySet();
    private final AtomicReference<Instant> ultimoEvento = new AtomicReference<>();

    public void procesar(PrestamoEventoDTO evento) {
        if (!procesados.add(evento.eventId())) {
            return; // idempotencia ante reentregas
        }
        if ("PRESTAMO".equals(evento.tipo())) {
            prestamos.incrementAndGet();
            porLibro.computeIfAbsent(evento.libroId() + " - " + evento.titulo(), k -> new AtomicLong())
                    .incrementAndGet();
            porUsuario.computeIfAbsent(String.valueOf(evento.usuario()), k -> new AtomicLong())
                    .incrementAndGet();
        } else {
            devoluciones.incrementAndGet();
        }
        ultimoEvento.set(evento.fecha());
    }

    public Map<String, Object> resumen() {
        Map<String, Object> r = new LinkedHashMap<>();
        r.put("totalPrestamos", prestamos.get());
        r.put("totalDevoluciones", devoluciones.get());
        r.put("prestamosActivos", Math.max(0, prestamos.get() - devoluciones.get()));
        r.put("librosMasPrestados", top(porLibro));
        r.put("usuariosMasActivos", top(porUsuario));
        r.put("ultimoEvento", ultimoEvento.get());
        return r;
    }

    private static Map<String, Long> top(Map<String, AtomicLong> contador) {
        return contador.entrySet().stream()
                .sorted((a, b) -> Long.compare(b.getValue().get(), a.getValue().get()))
                .limit(5)
                .collect(Collectors.toMap(Map.Entry::getKey, e -> e.getValue().get(),
                        (a, b) -> a, LinkedHashMap::new));
    }
}
