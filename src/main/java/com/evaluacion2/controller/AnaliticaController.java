package com.evaluacion2.controller;

import com.evaluacion2.service.AnaliticaPrestamosService;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.Map;

@RestController
@RequestMapping("/api/kafka/analitica")
public class AnaliticaController {

    private final AnaliticaPrestamosService analitica;

    public AnaliticaController(AnaliticaPrestamosService analitica) {
        this.analitica = analitica;
    }

    @GetMapping("/prestamos")
    public Map<String, Object> prestamos() {
        return analitica.resumen();
    }
}
