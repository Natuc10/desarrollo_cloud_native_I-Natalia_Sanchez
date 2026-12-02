# Pedidos360 completo en Docker Desktop

Este es el **unico archivo** que debes ejecutar para la demostracion integral: `docker-compose.pedidos360.yml`.

El grupo `pedidos360` contiene **servicios en contenedores independientes**, pero todos pertenecen al mismo proyecto Docker Compose. Es importante que sean independientes para cumplir la arquitectura de microservicios.

## Un solo arranque desde la carpeta Pedidos360

```powershell
git pull origin main
docker compose -f docker-compose.pedidos360.yml config --quiet
docker compose -f docker-compose.pedidos360.yml up -d --build
docker compose -f docker-compose.pedidos360.yml ps -a
```

No necesitas `docker run` ni iniciar otro Compose. Si borraste contenedores manualmente, Docker Compose los volvera a crear. Kafka-init debe terminar en `Exited (0)`, porque inicializa los topicos.

| Aplicacion | URL |
| --- | --- |
| Login Pedidos360 Angular/MSAL | http://localhost:4200/login |
| BFF protegido por JWT | http://localhost:8080/api/orders/events |
| RabbitMQ Management | http://localhost:15672 |
| API RabbitMQ estado | http://localhost:8086/api/mensajeria/estado |
| API administrador RabbitMQ | http://localhost:8087/api/rabbitmq |
| Kafka UI | http://localhost:8090 |
| Kafka Processor | http://localhost:8085/api/kafka/estado |
| Kafka Admin | http://localhost:8088/api/kafka/admin/topics |

## Flujo de demostracion desde Angular

1. Abrir http://localhost:4200/login e iniciar sesion con el boton de Microsoft. Se conserva el flujo MSAL y los roles previamente existentes.
2. En Pedidos, crear un nuevo pedido. Angular solicita un access token y envia un POST a `http://localhost:8080/api/orders/events`. En Chrome F12 -> Network -> Fetch/XHR se ve el codigo de respuesta HTTP (ideal: 202 Accepted).
3. El BFF autentica JWT y publica el evento en RabbitMQ `pedidos360.events` con routing key `order.created`, y tambien en Kafka `pedidos360.orders.created`.
4. `docker logs --tail 40 pedidos360-notificaciones`: comprobar `Evento recibido` y `ACK`.
5. `docker logs --tail 80 pedidos360-kafka-processor`: comprobar `KAFKA creado`, `KAFKA procesado`, `ANALYTICS` y `STREAMS`.
6. En Kafka UI -> Topics -> `pedidos360.orders.created`, buscar mensaje y observar key, partition y offset.

**F12 demuestra la peticion al BFF; los eventos Kafka/RabbitMQ NO apareceran como solicitudes HTTP del navegador.** Se demuestran con los logs y las interfaces RabbitMQ/Kafka UI.

## Arranque completo y persistencia de Docker

Este Compose incluye ZooKeeper, 3 brokers Kafka, Kafka UI, Kafka Processor, Kafka Admin, Angular, BFF, 3 RabbitMQ, Notificaciones y RabbitMQ Admin. Los topics se crean con `kafka-init`, despues arrancan procesador y BFF. Los servicios RabbitMQ esperan a que el nodo 1 este saludable.

El Docker Compose unificado reutiliza los nombres de los volumenes creados por las etapas previas (Kafka y RabbitMQ) siempre que aun existan; **no ejecutar `down -v`, `docker volume prune` ni borrar los volumenes desde Docker Desktop**.

### Diagnostico si el sistema no levanta completo

```powershell
docker compose -f docker-compose.pedidos360.yml ps -a
docker stats --no-stream
docker logs --tail 60 pedidos360-bff-ep5
docker logs --tail 60 pedidos360-angular
docker logs --tail 60 pedidos360-kafka-processor
docker logs --tail 60 pedidos360-notificaciones
```

Si el login abre pero el pedido falla, revisar el POST de Angular en Network y el status 401/403/500, mas los logs BFF.

### Recursos disponibles

Este proyecto ejecuta al mismo tiempo tres nodos RabbitMQ, tres brokers Kafka, ZooKeeper, 5 microservicios Spring Boot, Kafka UI y Nginx. Un equipo Docker Desktop limitado a menos de 4 GiB de RAM puede no soportar el sistema entero: **no hay garantia de buen rendimiento con 3.67 GiB**. Se han reducido los hilos, heaps Java y limites de CPU para una demo, pero si hay errores OOM hay que aumentar la memoria asignada a Docker/WSL2, sin borrar datos.

### Comprobar antes de presentar

- `http://localhost:4200/login` abre la vista.
- `http://localhost:8090` abre Kafka UI.
- `http://localhost:15672` abre RabbitMQ Management.
- `curl.exe -i http://localhost:8080/api/orders/events` responde `401` sin JWT (proteccion esperada).
- `curl.exe -i http://localhost:8086/api/mensajeria/estado` responde `200`.
- `curl.exe -i http://localhost:8085/api/kafka/estado` responde `200`.
- Un pedido desde Angular muestra `202` en F12 y mensajes en logs de ambos sistemas.

**Limitacion existente:** pedidos Angular siguen en memoria local del navegador y no constituyen persistencia en base de datos AWS; no declarar implementada esa parte.

Los otros archivos Docker Compose permanecen como referencia historica de evaluaciones anteriores. **Para la demostracion integrada usar solo el unificado**.
