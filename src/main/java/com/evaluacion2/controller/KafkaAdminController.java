package com.evaluacion2.controller;

import com.evaluacion2.dto.KafkaDtos.*;
import com.evaluacion2.service.KafkaAdminService;
import jakarta.validation.Valid;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.util.List;
import java.util.Map;

/**
 * API REST para administrar Kafka.
 *
 *  GET    /api/kafka/cluster                               brokers y controlador
 *  GET    /api/kafka/topics                                lista de tópicos
 *  GET    /api/kafka/topics/{nombre}                       particiones, réplicas, ISR y configuración
 *  POST   /api/kafka/topics                                crear tópico (con configuraciones)
 *  PUT    /api/kafka/topics/{nombre}/config                modificar / quitar configuraciones
 *  PUT    /api/kafka/topics/{nombre}/partitions            aumentar particiones
 *  DELETE /api/kafka/topics/{nombre}                       eliminar tópico
 *  GET    /api/kafka/consumer-groups                       lista de consumer groups
 *  GET    /api/kafka/consumer-groups/{id}                  miembros, asignación, offsets y lag
 *  POST   /api/kafka/consumer-groups/{id}/reset-offsets    mover offsets al inicio/fin
 *  DELETE /api/kafka/consumer-groups/{id}                  eliminar grupo (debe estar vacío)
 */
@RestController
@RequestMapping("/api/kafka")
public class KafkaAdminController {

    private final KafkaAdminService service;

    public KafkaAdminController(KafkaAdminService service) {
        this.service = service;
    }

    @GetMapping("/cluster")
    public ClusterInfo cluster() {
        return service.describirCluster();
    }

    @GetMapping("/topics")
    public List<String> listarTopicos() {
        return service.listarTopicos();
    }

    @GetMapping("/topics/{nombre}")
    public TopicoInfo describirTopico(@PathVariable String nombre) {
        return service.describirTopico(nombre);
    }

    @PostMapping("/topics")
    public ResponseEntity<TopicoInfo> crearTopico(@Valid @RequestBody CrearTopicoRequest request) {
        return ResponseEntity.status(HttpStatus.CREATED).body(service.crearTopico(request));
    }

    @PutMapping("/topics/{nombre}/config")
    public TopicoInfo modificarConfiguracion(@PathVariable String nombre,
                                             @RequestBody ModificarConfigRequest request) {
        return service.modificarConfiguracion(nombre, request);
    }

    @PutMapping("/topics/{nombre}/partitions")
    public TopicoInfo aumentarParticiones(@PathVariable String nombre,
                                          @Valid @RequestBody AumentarParticionesRequest request) {
        return service.aumentarParticiones(nombre, request.particiones());
    }

    @DeleteMapping("/topics/{nombre}")
    public Map<String, String> eliminarTopico(@PathVariable String nombre) {
        service.eliminarTopico(nombre);
        return Map.of("mensaje", "Tópico " + nombre + " eliminado");
    }

    @GetMapping("/consumer-groups")
    public List<ConsumerGroupResumen> listarConsumerGroups() {
        return service.listarConsumerGroups();
    }

    @GetMapping("/consumer-groups/{groupId}")
    public ConsumerGroupDetalle describirConsumerGroup(@PathVariable String groupId) {
        return service.describirConsumerGroup(groupId);
    }

    @PostMapping("/consumer-groups/{groupId}/reset-offsets")
    public ConsumerGroupDetalle resetearOffsets(@PathVariable String groupId,
                                                @Valid @RequestBody ResetOffsetsRequest request) {
        return service.resetearOffsets(groupId, request);
    }

    @DeleteMapping("/consumer-groups/{groupId}")
    public Map<String, String> eliminarConsumerGroup(@PathVariable String groupId) {
        service.eliminarConsumerGroup(groupId);
        return Map.of("mensaje", "Consumer group " + groupId + " eliminado");
    }
}
