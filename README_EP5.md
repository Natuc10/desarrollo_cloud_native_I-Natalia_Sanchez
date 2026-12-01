# Pedidos360 — Evaluación Parcial 5 (Kafka)

**Rama de implementación:** `feature/ep5-kafka`. Esta rama conserva Angular, JWT/Entra ID y RabbitMQ de EV3. La solución Kafka es complementaria; no reemplaza ni desactiva RabbitMQ.

## Correspondencia con la rúbrica oficial EP5

| Indicador | Archivos / evidencia |
| --- | --- |
| Cliente Kafka, bootstrap, serializers, consumer group (12%) | `ms-pedidos360-bff/src/main/resources/application.properties`, `ms-pedidos360-kafka/src/main/resources/application.properties` |
| Productores/consumidores con dos tópicos (12%) | `KafkaOrderPublisher`, `OrderKafkaListeners`: `pedidos360.orders.created` y `pedidos360.orders.analytics` |
| Administrador de tópicos (6%) | `ms-pedidos360-kafka-admin`: endpoints REST de CRUD, configuración y consulta |
| Productor DTO y serialización (14%) | `OrderCreatedEvent`, JsonMapper, KafkaTemplate, key `orderId` |
| `@KafkaListener` y lógica desacoplada (14%) | `OrderKafkaListeners` + `OrderProcessingService` |
| Manejo de errores (12%) | `KafkaErrorConfig`: validaciones, 2 reintentos, `.DLT`, logs |
| Particiones, réplicas, retención (12%) | `docker-compose.kafka.yml` + `kafka/create-topics.sh` |
| Consumer groups (12%) | `pedidos360-processor`, `pedidos360-audit`, `pedidos360-analytics-view`, `pedidos360-slow-demo` |
| Administración de grupos y topics (6%) | Kafka UI `localhost:8090`, API admin `localhost:8088`, herramientas Kafka CLI |

**Nota:** la configuración aún requiere pruebas reales en tu computador (no se ha certificado un despliegue). Cada archivo fuente Java necesita compilación. El workflow de CI intenta compilar Angular y los servicios cuando GitHub Actions está habilitado.

## Infraestructura EP5 (requisito literal de la pauta)

`docker-compose.kafka.yml` inicia **ZooKeeper + 3 brokers Kafka + Kafka UI + inicializador de topics** en una red Docker independiente de RabbitMQ. Se usa Confluent 7.9.x, última línea con soporte ZooKeeper, porque así lo pide literalmente la rúbrica. Una instalación más nueva de Kafka usaría KRaft.

- Kafka para apps en Windows: `localhost:9092,localhost:9093,localhost:9094`
- Kafka entre contenedores: `kafka-1:29092,kafka-2:29092,kafka-3:29092`
- Kafka UI: http://localhost:8090
- RabbitMQ Management: http://localhost:15672 (si se inicia EV3)
- API de eventos BFF autenticada: http://localhost:8080/api/orders/events
- API demo Kafka: http://localhost:8085/api/kafka
- API admin Kafka (solo localhost): http://localhost:8088/api/kafka/admin

**No ejecutar simultáneamente el Kafka KRaft anterior y el nuevo Compose ZooKeeper** sobre los mismos puertos. En el equipo Duoc donde se ejecutó `pedidos360-kafka` de la etapa inicial, primero `docker compose -f docker-compose.kafka.yml down` desde la versión anterior, o `docker rm -f pedidos360-kafka pedidos360-kafka-ui` si el archivo local ya cambió. No usar `down -v` si se requieren los datos anteriores.

## Iniciar por Docker (no requiere Java ni Maven en Windows)

En una terminal PowerShell desde `Pedidos360`:

```powershell
docker compose -f docker-compose.kafka.yml up -d
docker compose -f docker-compose.kafka.yml ps -a
docker logs pedidos360-kafka-init
docker exec pedidos360-kafka-1 kafka-topics --bootstrap-server kafka-1:29092 --list
```

El inicializador puede tardar hasta que los tres brokers acepten conexiones. Requiere recursos suficientes para tres brokers y ZooKeeper.

Luego:

```powershell
docker compose -f docker-compose.ep5-apps.yml up -d --build
docker compose -f docker-compose.ep5-apps.yml ps
```

Esto compila y ejecuta el procesador (`8085`) y el administrador (`8088`). Si se desea el BFF con login Microsoft y RabbitMQ, iniciar primero el Compose RabbitMQ y después:

```powershell
docker compose -f docker-compose.rabbitmq.yml up -d
docker compose -f docker-compose.ep5-apps.yml --profile full up -d --build
```

El perfil `full` usa `pedidos360_pedidos360-mq` como nombre de red EV3. No ejecutar además un BFF local que use el puerto 8080.

**Advertencia de seguridad:** el administrador y API demo NO tienen JWT; se publican SOLO en `127.0.0.1`. No desplegar las configuraciones PLAINTEXT ni el API administrador sin autenticación a Internet.

## Flujo real de Pedidos360

1. Angular hace login mediante Microsoft y obtiene Access Token.
2. Crea un pedido y llama a `POST /api/orders/events` del BFF con Bearer JWT.
3. BFF valida token, publica RabbitMQ para notificaciones y envía Kafka (key = ID del pedido).
4. Kafka `pedidos360.orders.created`: grupos independientes `pedidos360-audit` y `pedidos360-processor`.
5. Processor valida DTO y produce en `pedidos360.orders.analytics`.
6. `pedidos360-analytics-view` procesa métricas; Kafka Streams calcula conteos por cliente y ventanas de 5 minutos con state stores y changelogs.
7. Eventos permanentes o JSON erróneo pasan a `pedidos360.orders.created.DLT`; eventos TEMPORAL se reintentan dos veces.

`ms-pedidos360-kafka` publica respuestas de demo de Kafka sin exigir el login para pruebas locales. El BFF sigue exigiendo JWT. Para fines docentes, **los pedidos de Angular siguen en memoria y no están persistidos en DB**.

## Topics previstos

| Topic | Particiones | Replicas | Retención |
| --- | --- | --- | --- |
| `pedidos360.orders.created` | 3 | 3 | 24h |
| `pedidos360.orders.analytics` | 3 | 3 | 1h |
| `pedidos360.orders.metrics` | 3 | 3 | 24h |
| `pedidos360.orders.created.DLT` | 3 | 3 | 7 días |
| `pedidos360.orders.analytics.DLT` | 3 | 3 | 7 días |
| `pedidos360.load-test` | 3 | 3 | 5min y 50 MiB de retención |
| `pedidos360.load-test.DLT` | 3 | 3 | 7 días |

Para métricas y lag usar Kafka UI → Topics / Consumers. Para pruebas de carga limitadas usar `POST /api/kafka/demo/load?count=1000`; se limita a 10.000 eventos por solicitud para no saturar equipos de laboratorio.

Ver **`PRUEBAS_EP5.md`** para todos los comandos demostrables en vivo.

## Estado de AWS y persistencia cloud

No es necesario desplegar Kafka en AWS para cumplir los indicadores de Kafka. La pauta **sí exige una integración de base de datos cloud**; este repositorio todavía no demuestra conexión real a una base de datos administrada ni tablas de pedidos persistentes. Para terminarla se necesita saber motor/endpoint/cloud resource y acceso de prueba, sin publicar credenciales. Ver `AWS_PENDIENTE_EP5.md`.

## Entrega

Según la pauta, publicar el frontend Angular y los microservicios backend en los dos GitHub oficiales y enviar los enlaces por AVA y correo docente. La rama de trabajo no sustituye automáticamente esos dos repositorios de entrega.
