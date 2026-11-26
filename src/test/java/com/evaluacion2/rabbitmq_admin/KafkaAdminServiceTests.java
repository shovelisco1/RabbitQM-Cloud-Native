package com.evaluacion2.rabbitmq_admin;

import com.evaluacion2.dto.KafkaDtos.*;
import com.evaluacion2.service.AnaliticaPrestamosService;
import com.evaluacion2.service.KafkaAdminService;
import org.apache.kafka.common.errors.TopicExistsException;
import org.apache.kafka.common.errors.UnknownTopicOrPartitionException;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.test.context.EmbeddedKafka;

import java.time.Instant;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

@SpringBootTest
@EmbeddedKafka(count = 1, topics = "libros.prestamos", partitions = 3)
class KafkaAdminServiceTests {

    @Autowired
    private KafkaAdminService service;

    @Autowired
    private AnaliticaPrestamosService analitica;

    @Autowired
    private KafkaTemplate<Object, Object> kafkaTemplate;

    @Test
    void cicloDeVidaCompletoDeUnTopico() throws Exception {
        TopicoInfo creado = service.crearTopico(new CrearTopicoRequest(
                "prueba.admin", 2, (short) 1,
                Map.of("cleanup.policy", "delete", "retention.ms", "3600000")));

        assertEquals(2, creado.particiones());
        assertEquals("3600000", creado.configuracionesPersonalizadas().get("retention.ms"));
        assertTrue(service.listarTopicos().contains("prueba.admin"));

        assertThrows(TopicExistsException.class, () -> service.crearTopico(
                new CrearTopicoRequest("prueba.admin", 1, (short) 1, null)));

        TopicoInfo modificado = service.modificarConfiguracion("prueba.admin",
                new ModificarConfigRequest(Map.of("retention.ms", "7200000"), List.of("cleanup.policy")));
        assertEquals("7200000", modificado.configuracionesPersonalizadas().get("retention.ms"));
        assertFalse(modificado.configuracionesPersonalizadas().containsKey("cleanup.policy"));

        assertEquals(4, service.aumentarParticiones("prueba.admin", 4).particiones());

        service.eliminarTopico("prueba.admin");
        // La eliminación es asíncrona en el broker: se espera a que desaparezca.
        long limite = System.currentTimeMillis() + 15_000;
        while (service.listarTopicos().contains("prueba.admin") && System.currentTimeMillis() < limite) {
            Thread.sleep(200);
        }
        assertFalse(service.listarTopicos().contains("prueba.admin"));
        assertThrows(UnknownTopicOrPartitionException.class, () -> service.describirTopico("prueba.admin"));
    }

    @Test
    void clusterYConsumerGroupDeAnalitica() throws Exception {
        assertFalse(service.describirCluster().brokers().isEmpty());

        kafkaTemplate.send("libros.prestamos", "1", """
                {"eventId":"e-1","tipo":"PRESTAMO","libroId":1,"titulo":"Rayuela",
                 "usuario":"ana@duocuc.cl","fecha":"%s"}""".formatted(Instant.now())).get();

        long limite = System.currentTimeMillis() + 30_000;
        while (((Number) analitica.resumen().get("totalPrestamos")).longValue() < 1
                && System.currentTimeMillis() < limite) {
            Thread.sleep(200);
        }
        assertEquals(1L, analitica.resumen().get("totalPrestamos"));

        assertTrue(service.listarConsumerGroups().stream()
                .anyMatch(g -> g.groupId().equals("biblioteca-analitica")));
        ConsumerGroupDetalle grupo = service.describirConsumerGroup("biblioteca-analitica");
        assertFalse(grupo.miembros().isEmpty());
        assertFalse(grupo.offsets().isEmpty());
    }
}
