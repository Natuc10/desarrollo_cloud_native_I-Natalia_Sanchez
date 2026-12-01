# EP5 — Guion de pruebas para presentación en vivo (PowerShell)

Requisito previo: `docker compose -f docker-compose.kafka.yml up -d`; inicializador `pedidos360-kafka-init` completado; `docker compose -f docker-compose.ep5-apps.yml up -d --build` y Kafka UI en http://localhost:8090. **Son resultados esperados, no capturas ni tests ya ejecutados en tu computador.**

## 1. Brokers ZooKeeper y topics con particiones/réplicas

```powershell
docker ps --format "table {{.Names}}\t{{.Status}}"
docker logs --tail 25 pedidos360-kafka-init
docker exec pedidos360-kafka-1 kafka-topics --bootstrap-server kafka-1:29092 --describe --topic pedidos360.orders.created
```

Esperado: particiones 0,1,2; factor de replicación 3; brokers 1,2,3. Kafka UI → Brokers y Topics.

## 2. Evento OK: key, partition, offset y analytics

```powershell
Invoke-RestMethod -Method Post -Uri "http://localhost:8085/api/kafka/demo/orders" -ContentType "application/json" -Body '{"orderId":"ORD-K001","customerName":"Cliente Demo","total":5990,"failureMode":"OK"}'
docker logs --tail 50 pedidos360-kafka-processor
```

Esperado: JSON con `topic`, `key`, `partition`, `offset`; logs `KAFKA creado`, `KAFKA procesado`, `ANALYTICS`, `STREAMS`. Topic derivado `pedidos360.orders.analytics`.

## 3. Orden de eventos por key

Publicar varias veces `ORD-K001` con modo OK, repetir con `ORD-K002`. En Kafka UI → Topics → Messages verificar que la misma key cae en una única partición y los offsets de esa partición aumentan.

## 4. Error permanente y DLT

```powershell
Invoke-RestMethod -Method Post -Uri "http://localhost:8085/api/kafka/demo/orders" -ContentType "application/json" -Body '{"orderId":"ORD-K002","customerName":"Cliente Demo","total":9990,"failureMode":"PERMANENTE"}'
docker logs --tail 50 pedidos360-kafka-processor
```

Esperado: validación falla, error handler envía a `pedidos360.orders.created.DLT`; observarlo en Kafka UI → Topics → Messages. A diferencia de RabbitMQ, el evento se conserva por retención, aunque el grupo lector avance su offset.

## 5. Error temporal y reintentos

```powershell
Invoke-RestMethod -Method Post -Uri "http://localhost:8085/api/kafka/demo/orders" -ContentType "application/json" -Body '{"orderId":"ORD-K003","customerName":"Cliente Demo","total":1990,"failureMode":"TEMPORAL"}'
docker logs --tail 60 pedidos360-kafka-processor
```

Esperado: intentos 1 y 2 fallan, tercero OK y se publica evento analytics. No debería terminar en DLT.

## 6. Consumer groups y lag

```powershell
docker exec pedidos360-kafka-1 kafka-consumer-groups --bootstrap-server kafka-1:29092 --list
docker exec pedidos360-kafka-1 kafka-consumer-groups --bootstrap-server kafka-1:29092 --describe --group pedidos360-processor
```

Grupos: processor, audit, analytics-view, slow-demo y Streams. En Kafka UI → Consumers comprobar las particiones asignadas y lag. Hay 3 consumidores concurrentes por grupo para repartir 3 particiones.

## 7. Carga controlada: 1000 mensajes

```powershell
Invoke-RestMethod -Method Post -Uri "http://localhost:8085/api/kafka/demo/load?count=1000"
docker exec pedidos360-kafka-1 kafka-consumer-groups --bootstrap-server kafka-1:29092 --describe --group pedidos360-slow-demo
```

En Kafka UI → Consumers → `pedidos360-slow-demo` revisar el lag (puede crecer durante el envío y bajar después). No inventar throughput; mostrar el dato real de `mensajesPorSegundo`.

## 8. Administrador REST: crear, modificar, listar y eliminar topic

```powershell
Invoke-RestMethod http://localhost:8088/api/kafka/admin/topics
Invoke-RestMethod -Method Post -Uri "http://localhost:8088/api/kafka/admin/topics" -ContentType "application/json" -Body '{"name":"demo.pedidos","partitions":3,"replicationFactor":3,"retentionMs":300000,"cleanupPolicy":"delete"}'
Invoke-RestMethod "http://localhost:8088/api/kafka/admin/topics/demo.pedidos"
Invoke-RestMethod -Method Patch -Uri "http://localhost:8088/api/kafka/admin/topics/demo.pedidos/partitions" -ContentType "application/json" -Body '{"partitions":4}'
Invoke-RestMethod -Method Patch -Uri "http://localhost:8088/api/kafka/admin/topics/demo.pedidos/config" -ContentType "application/json" -Body '{"key":"retention.ms","value":"600000"}'
Invoke-RestMethod -Method Delete -Uri "http://localhost:8088/api/kafka/admin/topics/demo.pedidos"
```

La API permite mutaciones sólo a tópicos de demo para evitar destruir los tópicos de producción. Los topics de negocio siguen intactos.

## 9. Administrador de grupos

```powershell
Invoke-RestMethod http://localhost:8088/api/kafka/admin/groups
Invoke-RestMethod http://localhost:8088/api/kafka/admin/groups/pedidos360-processor/offsets
```

## 10. Conservar RabbitMQ

```powershell
docker compose -f docker-compose.rabbitmq.yml up -d
docker exec pedidos360-rabbitmq-1 rabbitmqctl cluster_status
```

El BFF con login Microsoft se inicia con `docker compose -f docker-compose.ep5-apps.yml --profile full up -d --build`. Crear un pedido en Angular, observar tanto logs RabbitMQ como Kafka. El backend debe publicar en ambos sin perder la notificación Rabbit.

## 11. Comandos de diagnóstico

```powershell
docker compose -f docker-compose.kafka.yml ps -a
docker compose -f docker-compose.ep5-apps.yml ps
docker logs --tail 100 pedidos360-kafka-processor
docker logs --tail 100 pedidos360-kafka-admin
docker logs --tail 80 pedidos360-kafka-1
```

Si falla algún comando, conservar el error completo para depurar. **No usar `docker compose down -v`** porque borra los volúmenes de Kafka.
