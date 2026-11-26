package com.evaluacion2.service;

import com.evaluacion2.dto.KafkaDtos.*;
import org.apache.kafka.clients.admin.*;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.KafkaFuture;
import org.apache.kafka.common.Node;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.config.ConfigResource;
import org.apache.kafka.common.config.TopicConfig;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

import java.util.*;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.stream.Collectors;

/**
 * Capa de administración de Kafka construida sobre AdminClient.
 *
 * Permite: inspeccionar el clúster, crear / listar / describir / eliminar tópicos,
 * modificar sus configuraciones (retención, cleanup.policy, etc.), aumentar
 * particiones, e inspeccionar / resetear / eliminar consumer groups.
 */
@Service
public class KafkaAdminService {

    private static final Logger log = LoggerFactory.getLogger(KafkaAdminService.class);
    private static final long TIMEOUT_SEGUNDOS = 15;

    /** Configuraciones que siempre se muestran al describir un tópico. */
    private static final List<String> CONFIGS_CLAVE = List.of(
            TopicConfig.CLEANUP_POLICY_CONFIG,
            TopicConfig.RETENTION_MS_CONFIG,
            TopicConfig.RETENTION_BYTES_CONFIG,
            TopicConfig.MIN_IN_SYNC_REPLICAS_CONFIG,
            TopicConfig.SEGMENT_MS_CONFIG,
            TopicConfig.MAX_MESSAGE_BYTES_CONFIG,
            TopicConfig.COMPRESSION_TYPE_CONFIG);

    private final Admin admin;

    public KafkaAdminService(Admin admin) {
        this.admin = admin;
    }

    // ================= Clúster =================

    public ClusterInfo describirCluster() {
        DescribeClusterResult r = admin.describeCluster();
        List<BrokerInfo> brokers = esperar(r.nodes()).stream()
                .sorted(Comparator.comparingInt(Node::id))
                .map(KafkaAdminService::broker)
                .toList();
        Node controlador = esperar(r.controller());
        return new ClusterInfo(esperar(r.clusterId()),
                controlador == null || controlador.isEmpty() ? null : broker(controlador), brokers);
    }

    // ================= Tópicos =================

    public List<String> listarTopicos() {
        return esperar(admin.listTopics(new ListTopicsOptions().listInternal(false)).names())
                .stream().sorted().toList();
    }

    public TopicoInfo describirTopico(String nombre) {
        TopicDescription descripcion = esperar(
                admin.describeTopics(List.of(nombre)).allTopicNames()).get(nombre);

        List<ParticionInfo> particiones = descripcion.partitions().stream()
                .map(p -> new ParticionInfo(
                        p.partition(),
                        p.leader() == null ? null : p.leader().id(),
                        p.replicas().stream().map(Node::id).toList(),
                        p.isr().stream().map(Node::id).toList()))
                .toList();

        ConfigResource recurso = new ConfigResource(ConfigResource.Type.TOPIC, nombre);
        Config config = esperar(admin.describeConfigs(List.of(recurso)).all()).get(recurso);

        Map<String, String> personalizadas = new TreeMap<>();
        Map<String, String> clave = new LinkedHashMap<>();
        for (ConfigEntry entry : config.entries()) {
            if (entry.source() == ConfigEntry.ConfigSource.DYNAMIC_TOPIC_CONFIG) {
                personalizadas.put(entry.name(), entry.value());
            }
        }
        for (String nombreConfig : CONFIGS_CLAVE) {
            ConfigEntry entry = config.get(nombreConfig);
            if (entry != null) {
                clave.put(nombreConfig, entry.value());
            }
        }

        int replicas = particiones.isEmpty() ? 0 : particiones.get(0).replicas().size();
        return new TopicoInfo(nombre, particiones.size(), replicas, particiones, personalizadas, clave);
    }

    public TopicoInfo crearTopico(CrearTopicoRequest request) {
        NewTopic topico = new NewTopic(request.nombre(), request.particiones(), request.replicas());
        if (request.configuraciones() != null && !request.configuraciones().isEmpty()) {
            topico.configs(request.configuraciones());
        }
        esperar(admin.createTopics(List.of(topico)).all());
        log.info("Tópico creado: {} (particiones={}, replicas={}, configs={})",
                request.nombre(), request.particiones(), request.replicas(), request.configuraciones());
        return describirTopico(request.nombre());
    }

    public TopicoInfo modificarConfiguracion(String nombre, ModificarConfigRequest request) {
        List<AlterConfigOp> operaciones = new ArrayList<>();
        if (request.configuraciones() != null) {
            request.configuraciones().forEach((k, v) -> operaciones.add(
                    new AlterConfigOp(new ConfigEntry(k, v), AlterConfigOp.OpType.SET)));
        }
        if (request.eliminar() != null) {
            request.eliminar().forEach(k -> operaciones.add(
                    new AlterConfigOp(new ConfigEntry(k, null), AlterConfigOp.OpType.DELETE)));
        }
        if (operaciones.isEmpty()) {
            throw new IllegalArgumentException("Debes indicar 'configuraciones' o 'eliminar'");
        }

        ConfigResource recurso = new ConfigResource(ConfigResource.Type.TOPIC, nombre);
        esperar(admin.incrementalAlterConfigs(Map.of(recurso, operaciones)).all());
        log.info("Configuración del tópico {} modificada: {}", nombre, request);
        return describirTopico(nombre);
    }

    public TopicoInfo aumentarParticiones(String nombre, int total) {
        esperar(admin.createPartitions(Map.of(nombre, NewPartitions.increaseTo(total))).all());
        log.info("Tópico {} ahora tiene {} particiones", nombre, total);
        return describirTopico(nombre);
    }

    public void eliminarTopico(String nombre) {
        esperar(admin.deleteTopics(List.of(nombre)).all());
        log.info("Tópico eliminado: {}", nombre);
    }

    // ================= Consumer groups =================

    public List<ConsumerGroupResumen> listarConsumerGroups() {
        return esperar(admin.listGroups().all()).stream()
                .filter(g -> "consumer".equals(g.protocol()) || g.isSimpleConsumerGroup()
                        || g.type().map(t -> t.toString().equalsIgnoreCase("consumer")).orElse(false))
                .map(g -> new ConsumerGroupResumen(
                        g.groupId(),
                        g.groupState().map(Object::toString).orElse("DESCONOCIDO"),
                        g.type().map(Object::toString).orElse("classic")))
                .sorted(Comparator.comparing(ConsumerGroupResumen::groupId))
                .toList();
    }

    public ConsumerGroupDetalle describirConsumerGroup(String groupId) {
        ConsumerGroupDescription d = esperar(
                admin.describeConsumerGroups(List.of(groupId)).all()).get(groupId);

        List<MiembroInfo> miembros = d.members().stream()
                .map(m -> new MiembroInfo(m.consumerId(), m.clientId(), m.host(),
                        m.assignment().topicPartitions().stream()
                                .map(tp -> tp.topic() + "-" + tp.partition())
                                .sorted().toList()))
                .toList();

        Map<TopicPartition, OffsetAndMetadata> confirmados = esperar(
                admin.listConsumerGroupOffsets(groupId).partitionsToOffsetAndMetadata());

        Map<TopicPartition, OffsetSpec> consulta = confirmados.keySet().stream()
                .collect(Collectors.toMap(tp -> tp, tp -> OffsetSpec.latest()));
        Map<TopicPartition, ListOffsetsResult.ListOffsetsResultInfo> finales =
                consulta.isEmpty() ? Map.of() : esperar(admin.listOffsets(consulta).all());

        List<OffsetInfo> offsets = confirmados.entrySet().stream()
                .filter(e -> e.getValue() != null)
                .map(e -> {
                    long confirmado = e.getValue().offset();
                    long fin = finales.containsKey(e.getKey()) ? finales.get(e.getKey()).offset() : confirmado;
                    return new OffsetInfo(e.getKey().topic(), e.getKey().partition(),
                            confirmado, fin, Math.max(0, fin - confirmado));
                })
                .sorted(Comparator.comparing(OffsetInfo::topico).thenComparingInt(OffsetInfo::particion))
                .toList();

        long lagTotal = offsets.stream().mapToLong(OffsetInfo::lag).sum();

        return new ConsumerGroupDetalle(d.groupId(), String.valueOf(d.groupState()),
                d.partitionAssignor(), d.coordinator() == null ? null : d.coordinator().id(),
                miembros, offsets, lagTotal);
    }

    /**
     * Mueve los offsets del grupo al inicio o al final del tópico.
     * Kafka sólo lo permite si el grupo no tiene consumidores activos.
     */
    public ConsumerGroupDetalle resetearOffsets(String groupId, ResetOffsetsRequest request) {
        TopicDescription descripcion = esperar(
                admin.describeTopics(List.of(request.topico())).allTopicNames()).get(request.topico());

        OffsetSpec spec = request.estrategia() == EstrategiaReset.EARLIEST
                ? OffsetSpec.earliest() : OffsetSpec.latest();
        Map<TopicPartition, OffsetSpec> consulta = descripcion.partitions().stream()
                .collect(Collectors.toMap(p -> new TopicPartition(request.topico(), p.partition()), p -> spec));

        Map<TopicPartition, OffsetAndMetadata> nuevos = esperar(admin.listOffsets(consulta).all())
                .entrySet().stream()
                .collect(Collectors.toMap(Map.Entry::getKey, e -> new OffsetAndMetadata(e.getValue().offset())));

        esperar(admin.alterConsumerGroupOffsets(groupId, nuevos).all());
        log.info("Offsets del grupo {} en {} reseteados a {}", groupId, request.topico(), request.estrategia());
        return describirConsumerGroup(groupId);
    }

    public void eliminarConsumerGroup(String groupId) {
        esperar(admin.deleteConsumerGroups(List.of(groupId)).all());
        log.info("Consumer group eliminado: {}", groupId);
    }

    // ================= Utilidades =================

    private static BrokerInfo broker(Node n) {
        return new BrokerInfo(n.id(), n.host(), n.port(), n.rack());
    }

    /** Espera el resultado del AdminClient propagando la causa real del error. */
    private static <T> T esperar(KafkaFuture<T> futuro) {
        try {
            return futuro.get(TIMEOUT_SEGUNDOS, TimeUnit.SECONDS);
        } catch (ExecutionException e) {
            Throwable causa = e.getCause() == null ? e : e.getCause();
            if (causa instanceof RuntimeException re) {
                throw re;
            }
            throw new IllegalStateException(causa.getMessage(), causa);
        } catch (TimeoutException e) {
            throw new KafkaNoDisponibleException("Kafka no respondió en " + TIMEOUT_SEGUNDOS + " segundos");
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Operación interrumpida", e);
        }
    }

    public static class KafkaNoDisponibleException extends RuntimeException {
        public KafkaNoDisponibleException(String mensaje) {
            super(mensaje);
        }
    }
}
