# Docker Desktop: un solo grupo "pedidos360"

Para agrupar en un mismo proyecto Docker los contenedores del Kafka (ZooKeeper, brokers, UI) y las aplicaciones EP5, utilizar **exclusivamente** `docker-compose.pedidos360.yml`, en vez de lanzar los dos archivos anteriores por separado.

El nuevo archivo **NO borra datos**. Sus volúmenes Kafka tienen los nombres explícitos de los volúmenes de los dos proyectos anteriores para conservarlos.

## Migrar desde los dos grupos anteriores (PowerShell)

Ejecutar desde la carpeta `Pedidos360`. Primero detener y eliminar **solamente los contenedores/redes de los dos proyectos anteriores**, sin `-v`:

```powershell
docker compose -f docker-compose.ep5-apps.yml down
docker compose -f docker-compose.kafka.yml down
```

A continuación, validar y levantar el proyecto unificado:

```powershell
docker compose -f docker-compose.pedidos360.yml config --quiet
docker compose -f docker-compose.pedidos360.yml up -d --build
docker compose -f docker-compose.pedidos360.yml ps -a
```

Aparecerá **un grupo `pedidos360`** en Docker Desktop. El `kafka-init` puede figurar como `Exited (0)`: ejecutó el script y terminó. Los demás deberían quedar `Up`.

**No ejecutar `down -v` ni `docker volume prune`**, ya que eliminarían datos. Si `up` emite advertencias de volúmenes creados por otro proyecto, son esperables al reutilizar los mismos nombres de volumen.

El servicio `bff` está bajo el perfil `full` porque necesita además RabbitMQ. Para la demostración de Kafka aislado, no se debe habilitarlo. El archivo `docker-compose.rabbitmq.yml` sigue disponible para las pruebas EV3.

Puertos:
- Kafka UI: http://localhost:8090
- Processor: http://localhost:8085
- Kafka Admin: http://localhost:8088
- Kafka brokers: 9092, 9093, 9094

En cualquier instalación limpia, los volúmenes se crean automáticamente con sus nombres estables.

No iniciar los archivos antiguos simultáneamente con el unificado: comparten nombres de contenedores y puertos.
