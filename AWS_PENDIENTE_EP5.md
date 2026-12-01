# Pendiente: integración de base de datos cloud / AWS

La pauta EP5 incluye un requisito específico de **backend con base de datos cloud, entidades, repositorios y propiedades de conexión**. La infraestructura Kafka de este repositorio se ejecuta localmente en Docker y no necesita créditos AWS para operar.

Estado verificado de la implementación anterior:
- Login Microsoft Entra ID mediante MSAL y validación JWT en BFF.
- BFF publica eventos; RabbitMQ envía notificaciones y Kafka procesa eventos.
- Los pedidos del frontend están en una lista temporal Angular; **no hay demostración de persistencia cloud** en el flujo actual.

Para configurar y probar AWS RDS/Aurora (o la base de datos cloud de la asignatura) hacen falta:
1. Motor de base de datos usado en clase (PostgreSQL, MySQL u otro).
2. Endpoint DNS, puerto, nombre de base de datos y esquema (no contraseñas).
3. Restricciones de red (Security Group, VPN, red de la sala).
4. Confirmar si ya existe una tabla de pedidos o si debe crearse mediante migraciones.
5. Usuario y contraseña sólo vía variables de entorno/secrets locales (jamás publicarlos en GitHub ni enviarlos en chats).

No confundir AWS API Gateway configurado en entregas anteriores con evidencia de persistencia en BD. No declarar la conexión cloud terminada sin ejecutar y verificar una operación de lectura/escritura real.
