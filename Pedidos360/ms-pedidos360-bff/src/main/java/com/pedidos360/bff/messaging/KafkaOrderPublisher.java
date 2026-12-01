package com.pedidos360.bff.messaging;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;
import tools.jackson.databind.json.JsonMapper;

/** BFF -> tópico Kafka; usa key por orderId para preservar el orden por pedido. */
@Service
public class KafkaOrderPublisher {
    private static final Logger log = LoggerFactory.getLogger(KafkaOrderPublisher.class);
    private final KafkaTemplate<String, String> kafka;
    private final JsonMapper json;
    private final String topic;
    private final boolean enabled;

    public record OrderCreatedEvent(
        String eventId,
        String orderId,
        String customerName,
        BigDecimal total,
        String failureMode,
        Instant occurredAt
    ) {}

    public KafkaOrderPublisher(KafkaTemplate<String, String> kafka, JsonMapper json,
        @Value("${pedidos360.kafka.topics.created}") String topic,
        @Value("${pedidos360.kafka.enabled:true}") boolean enabled) {
        this.kafka = kafka;
        this.json = json;
        this.topic = topic;
        this.enabled = enabled;
    }

    public void publicar(String orderId, String customerName, String failureMode, BigDecimal total) {
        if (!enabled) {
            throw new IllegalStateException("Kafka esta deshabilitado");
        }
        var evento = new OrderCreatedEvent(
            UUID.randomUUID().toString(), orderId, customerName, total, failureMode, Instant.now());
        var payload = json.writeValueAsString(evento);
        kafka.send(topic, orderId, payload).whenComplete((resultado, error) -> {
            if (error != null) {
                log.error("KAFKA envio fallido orderId={} topic={}", orderId, topic, error);
            } else {
                var metadata = resultado.getRecordMetadata();
                log.info("KAFKA enviado orderId={} topic={} partition={} offset={}",
                    orderId, metadata.topic(), metadata.partition(), metadata.offset());
            }
        });
    }

    public void publicarSinBloquearRabbit(String orderId, String customerName,
        String failureMode, BigDecimal total) {
        if (!enabled) return;
        try {
            publicar(orderId, customerName, failureMode, total);
        } catch (RuntimeException ex) {
            // La notificación RabbitMQ ya fue publicada y NO debe retroceder por una caída Kafka.
            log.warn("Kafka no disponible para {}, RabbitMQ conserva su flujo: {}", orderId, ex.toString());
        }
    }
}
