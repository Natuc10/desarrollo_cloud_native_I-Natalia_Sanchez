# Docker Desktop — un solo proyecto `pedidos360`

**Todos los componentes de la EV5 pueden aparecer bajo un solo grupo en Docker Desktop.** Cada microservicio se ejecuta en su propio contenedor, pero todos pertenecen al mismo proyecto de Docker Compose `pedidos360`.

El frontend Angular ahora se compila una vez y se sirve con Nginx; **no requiere `npm start` en segundo plano ni `docker run` independiente**. Esta configuración evita dejar un servidor Angular de desarrollo activo, especialmente en computadores con recursos limitados.

## Si antes levantaste Angular con `docker run`

Desde la carpeta `Pedidos360` en PowerShell, detener sólo el contenedor Angular anterior si existe:

```powershell
docker stop pedidos360-angular
```

No usar el ícono de papelera en Docker Desktop para borrar volúmenes. Tampoco ejecutar `docker compose down -v`.

## Actualizar y levantar sólo Angular, sin reiniciar Kafka

```powershell
git pull origin main
docker compose -f docker-compose.pedidos360.yml config --quiet
docker compose -f docker-compose.pedidos360.yml up -d --build --no-deps angular
docker compose -f docker-compose.pedidos360.yml ps -a
```

Abre http://localhost:4200/login. El inicio de sesión sigue siendo con Microsoft Entra ID.

**Si el navegador no carga**, consultar:

```powershell
docker logs --tail 60 pedidos360-angular
docker stats --no-stream
```

La construcción de Angular ocurre durante `--build`. Luego Nginx sirve archivos estáticos sin recompilar constantemente.

## Arranque de Kafka, administración y BFF

Para el flujo RabbitMQ + Kafka + Angular se necesitan sus servicios:
- `docker-compose.pedidos360.yml`: ZooKeeper, tres brokers, Kafka UI, processor, admin, frontend Angular.
- `docker-compose.rabbitmq.yml`: clúster de RabbitMQ de EV3.
- El servicio `bff` tiene perfil `full`; requiere la red RabbitMQ.

```powershell
docker compose -f docker-compose.rabbitmq.yml up -d
docker compose -f docker-compose.pedidos360.yml --profile full up -d --build
```

El BFF expone `localhost:8080`, Kafka UI `localhost:8090`, Angular `localhost:4200`. RabbitMQ conserva su propio proyecto Docker Compose (`pedidos360` según el directorio del repositorio); agruparlo también con todo Kafka necesitaría migrar la propiedad de sus contenedores y red y no es necesario para ejecutar la EV5.

**Si ves CPU muy alta**, identificar qué proceso la consume con `docker stats --no-stream`. Con sólo 8 CPU asignadas y los tres brokers más Spring Boot, la máquina puede saturarse. Para recuperar únicamente la pantalla de login, puedes detener temporalmente los brokers y el processor desde Docker Desktop; ello no borra volúmenes. Reanudarlos para las pruebas de Kafka.

## Si antes había dos grupos de Kafka y EP5

Ejecutar los comandos de migración (sin `-v`) sólo en caso de que aún existan esos dos proyectos:

```powershell
docker compose -f docker-compose.ep5-apps.yml down
docker compose -f docker-compose.kafka.yml down
docker compose -f docker-compose.pedidos360.yml up -d --build
```

El `kafka-init` normalmente termina con `Exited (0)`, lo que es correcto. Los nombres de volúmenes de Kafka se mantienen estables entre archivos para conservar datos. No mezclar los dos archivos antiguos con el unificado.
