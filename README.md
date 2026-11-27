# mensajeria-admin — Administrador de RabbitMQ y Kafka

Microservicio Spring Boot que administra la infraestructura de mensajería del
sistema **Tu Libro Online**. También incluye los `docker-compose` de toda la infraestructura.

| Componente | Qué hace |
|---|---|
| Administrador RabbitMQ | Crea y elimina colas, exchanges y bindings (`/api/admin`) |
| Administrador Kafka | Gestiona tópicos, configuraciones y consumer groups (`/api/kafka`) |
| Analítica en streaming | Consumer group `biblioteca-analitica` sobre `libros.prestamos` (`/api/kafka/analitica/prestamos`) |

## 1. Levantar la infraestructura

```bash
# Clúster RabbitMQ (3 nodos) -> http://localhost:15672 (guest/guest)
docker compose -f docker/docker-compose-rabbitmq.yml up -d

# Kafka: 3 Zookeeper (ensemble) + 3 brokers (localhost:9092, 9093, 9094)
docker compose -f docker/docker-compose-kafka.yml up -d

# Kafka-UI -> http://localhost:8090
docker compose -f docker/docker-compose-kafka-ui.yml up -d
```

Verificaciones útiles:

```bash
# Clúster RabbitMQ: deben aparecer los 3 nodos en "Running Nodes"
docker exec rabbitmq1 rabbitmqctl cluster_status

# Ensemble Zookeeper: un nodo "leader" y dos "follower"
for z in zookeeper1 zookeeper2 zookeeper3; do docker exec $z bash -c "echo srvr | nc localhost 2181 | grep Mode"; done

# Brokers registrados en Zookeeper: [1, 2, 3]
docker exec kafka1 zookeeper-shell zookeeper1:2181 ls /brokers/ids

# Tópicos con particiones, líder, réplicas e ISR
docker exec kafka1 kafka-topics --bootstrap-server kafka1:29092 --describe

# Offsets y lag de un consumer group
docker exec kafka1 kafka-consumer-groups --bootstrap-server kafka1:29092 --describe --group biblioteca-notificaciones
```

### Arquitectura Kafka y tolerancia a fallos

| Componente | Cantidad | Rol | Si se cae uno |
|---|---|---|---|
| Zookeeper | 3 (ensemble) | Guarda los metadatos del clúster: brokers vivos, controlador, configuración de tópicos. Decide por **quórum** (mayoría) | Quedan 2 de 3 (mayoría), se elige un nuevo líder y el clúster sigue |
| Broker Kafka | 3 | Almacena las particiones y atiende a productores y consumidores | Cada partición tiene réplicas en los otros brokers: una réplica del ISR pasa a ser líder |

Con `replication.factor=3`, `min.insync.replicas=2` y `acks=all`, cada evento se
confirma cuando está escrito en al menos 2 brokers: el sistema tolera la caída de 1
broker y de 1 Zookeeper **sin perder datos ni detener el servicio**.
`unclean.leader.election.enable=false` impide que una réplica desactualizada pase a ser
líder (se prioriza la consistencia).

## 2. Ejecutar el microservicio

```bash
./mvnw spring-boot:run      # puerto 8081
./mvnw test                 # pruebas con Kafka embebido
```

Variables de entorno opcionales: `KAFKA_BOOTSTRAP_SERVERS`, `RABBITMQ_ADDRESSES`,
`RABBITMQ_USER`, `RABBITMQ_PASSWORD`, `PORT`.

## 3. API de administración de Kafka

| Método | Ruta | Descripción |
|---|---|---|
| GET | `/api/kafka/cluster` | Brokers, controlador y clusterId |
| GET | `/api/kafka/topics` | Lista de tópicos |
| GET | `/api/kafka/topics/{nombre}` | Particiones, líder, réplicas, ISR y configuración |
| POST | `/api/kafka/topics` | Crear tópico con particiones, réplicas y configuraciones |
| PUT | `/api/kafka/topics/{nombre}/config` | Modificar o quitar configuraciones |
| PUT | `/api/kafka/topics/{nombre}/partitions` | Aumentar particiones |
| DELETE | `/api/kafka/topics/{nombre}` | Eliminar tópico |
| GET | `/api/kafka/consumer-groups` | Lista de consumer groups y su estado |
| GET | `/api/kafka/consumer-groups/{id}` | Miembros, particiones asignadas, offsets y lag |
| POST | `/api/kafka/consumer-groups/{id}/reset-offsets` | Mover offsets a EARLIEST/LATEST (grupo detenido) |
| DELETE | `/api/kafka/consumer-groups/{id}` | Eliminar grupo (debe estar vacío) |
| GET | `/api/kafka/analitica/prestamos` | Métricas en tiempo real de préstamos |

Ejemplos:

```bash
# Crear un tópico
curl -X POST localhost:8081/api/kafka/topics -H "Content-Type: application/json" -d '{
  "nombre": "libros.reservas", "particiones": 3, "replicas": 3,
  "configuraciones": {"cleanup.policy": "delete", "retention.ms": "259200000", "min.insync.replicas": "2"}
}'

# Cambiar la retención y volver cleanup.policy a su valor por defecto
curl -X PUT localhost:8081/api/kafka/topics/libros.reservas/config -H "Content-Type: application/json" -d '{
  "configuraciones": {"retention.ms": "86400000"}, "eliminar": ["cleanup.policy"]
}'

# Ver el lag del grupo de notificaciones
curl localhost:8081/api/kafka/consumer-groups/biblioteca-notificaciones

# Reprocesar todo el tópico en el grupo de analítica (detener antes el consumidor)
curl -X POST localhost:8081/api/kafka/consumer-groups/biblioteca-analitica/reset-offsets \
  -H "Content-Type: application/json" -d '{"topico": "libros.prestamos", "estrategia": "EARLIEST"}'
```

Errores de Kafka se traducen a HTTP: tópico existente → 409, tópico/grupo inexistente → 404,
configuración inválida → 400, Kafka no disponible → 503.

## 4. API de administración de RabbitMQ

| Método | Ruta | Cuerpo / parámetros |
|---|---|---|
| POST | `/api/admin/queues` | `{"name","durable","exclusive","autoDelete"}` |
| DELETE | `/api/admin/queues/{name}` | |
| POST | `/api/admin/exchanges` | `{"name","type":"direct|topic|fanout","durable","autoDelete"}` |
| DELETE | `/api/admin/exchanges/{name}` | |
| POST | `/api/admin/bindings` | `{"queue","exchange","routingKey"}` |
| DELETE | `/api/admin/bindings?queue=&exchange=&routingKey=` | |

## 5. Arquitectura Kafka del sistema

```
                    libros-service (8080)                          mensajeria-admin (8081)
 POST/DELETE libro ─► LibroKafkaProducer ─► libros.catalogo  ─► [biblioteca-catalogo-sync]
 prestar/devolver  ─► LibroKafkaProducer ─► libros.prestamos ─┬► [biblioteca-notificaciones] x3 hilos
                                                              ├► [biblioteca-auditoria]
                                                              └► [biblioteca-analitica] ◄── este servicio
                     fallos tras reintentos ─► *.DLT ─► [biblioteca-dlt-monitor] (log + /api/eventos/fallidos)
 prestar/devolver   ─► RabbitMQ biblioteca.exchange (direct) ─► libros.prestamos.cola / libros.devoluciones.cola (+DLQ)
 todas las acciones ─► RabbitMQ biblioteca.topic (topic, libro.#) ─► libros.notificaciones.cola (+DLQ)
```

**Por qué Kafka complementa a RabbitMQ:** RabbitMQ sigue resolviendo la mensajería
punto a punto (una cola, un consumidor, DLQ). Kafka agrega un **log de eventos
persistente y reprocesable**: varios consumer groups leen el mismo flujo de forma
independiente (notificaciones, auditoría, analítica) y pueden volver a leerlo
reseteando offsets. RabbitMQ y Kafka funcionan en paralelo: un fallo en uno no afecta al otro.

| Tópico | Particiones | Réplicas | Política | Justificación |
|---|---|---|---|---|
| `libros.prestamos` | 3 | 3 | `delete`, retención 7 días | Flujo transaccional: importa el histórico reciente |
| `libros.catalogo` | 3 | 3 | `compact` | Estado por libro: se conserva el último evento por clave |
| `*.DLT` | 3 | 3 | `delete`, retención 14 días | Mensajes fallidos, se guardan más tiempo para análisis |

`min.insync.replicas=2` + `acks=all` en el productor: cada evento queda escrito en
al menos 2 brokers, el sistema tolera la caída de 1 broker sin perder datos.
