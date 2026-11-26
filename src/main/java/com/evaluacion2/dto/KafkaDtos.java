package com.evaluacion2.dto;

import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Pattern;

import java.util.List;
import java.util.Map;

/** DTOs de entrada y salida del administrador de Kafka. */
public final class KafkaDtos {

    private KafkaDtos() {
    }

    // ---------- Peticiones ----------

    public record CrearTopicoRequest(
            @NotBlank
            @Pattern(regexp = "[a-zA-Z0-9._-]{1,249}", message = "sólo letras, números, '.', '_' y '-'")
            String nombre,
            @NotNull @Min(1) @Max(100) Integer particiones,
            @NotNull @Min(1) @Max(3) Short replicas,
            Map<String, String> configuraciones) {
    }

    /** Agrega/modifica configuraciones (configuraciones) y/o vuelve al valor por defecto (eliminar). */
    public record ModificarConfigRequest(
            Map<String, String> configuraciones,
            List<String> eliminar) {
    }

    public record AumentarParticionesRequest(@NotNull @Min(1) Integer particiones) {
    }

    public enum EstrategiaReset { EARLIEST, LATEST }

    public record ResetOffsetsRequest(@NotBlank String topico, @NotNull EstrategiaReset estrategia) {
    }

    // ---------- Respuestas ----------

    public record BrokerInfo(int id, String host, int puerto, String rack) {
    }

    public record ClusterInfo(String clusterId, BrokerInfo controlador, List<BrokerInfo> brokers) {
    }

    public record ParticionInfo(int particion, Integer lider, List<Integer> replicas, List<Integer> isr) {
    }

    public record TopicoInfo(String nombre, int particiones, int replicas,
                             List<ParticionInfo> detalleParticiones,
                             Map<String, String> configuracionesPersonalizadas,
                             Map<String, String> configuracionesClave) {
    }

    public record ConsumerGroupResumen(String groupId, String estado, String tipo) {
    }

    public record MiembroInfo(String consumerId, String clientId, String host, List<String> particionesAsignadas) {
    }

    public record OffsetInfo(String topico, int particion, long offsetConfirmado, long offsetFinal, long lag) {
    }

    public record ConsumerGroupDetalle(String groupId, String estado, String estrategiaAsignacion,
                                       Integer coordinador, List<MiembroInfo> miembros,
                                       List<OffsetInfo> offsets, long lagTotal) {
    }
}
