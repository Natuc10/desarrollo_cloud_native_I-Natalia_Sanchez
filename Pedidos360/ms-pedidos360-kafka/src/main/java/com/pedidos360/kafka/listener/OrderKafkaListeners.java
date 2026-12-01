package com.pedidos360.kafka.listener;

import com.pedidos360.kafka.dto.OrderCreatedEvent;
import com.pedidos360.kafka.dto.OrderAnalyticsEvent;
import com.pedidos360.kafka.service.OrderProcessingService;
import com.pedidos360.kafka.service.OrderStatistics;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;
import tools.jackson.databind.json.JsonMapper;

/** Dos tópicos + tres consumer groups; offset se confirma al finalizar el procesamiento. */
@Component
public class OrderKafkaListeners {
    private static final Logger log = LoggerFactory.getLogger(OrderKafkaListeners.class);
    private final JsonMapper json;
    private final KafkaTemplate<String, String> kafka;
    private final OrderProcessingService processor;
    private final OrderStatistics stats;
    private final String analyticsTopic;

    public OrderKafkaListeners(JsonMapper json, KafkaTemplate<String, String> kafka,
        OrderProcessingService processor, OrderStatistics stats,
        @Value("${pedidos360.kafka.topics.analytics}") String analyticsTopic) {
        this.json=json; this.kafka=kafka; this.processor=processor; this.stats=stats;
        this.analyticsTopic=analyticsTopic;
    }

    @KafkaListener(id = "pedidos360-processor", groupId = "pedidos360-processor",
        topics = "${pedidos360.kafka.topics.created}", concurrency = "3")
    public void receiveCreated(ConsumerRecord<String, String> record) {
        OrderCreatedEvent order;
        try { order=json.readValue(record.value(), OrderCreatedEvent.class); }
        catch (RuntimeException ex) { throw new IllegalArgumentException("JSON de pedido incorrecto", ex); }
        log.info("KAFKA creado topic={} partition={} offset={} key={} orderId={}",
            record.topic(), record.partition(), record.offset(), record.key(), order == null ? null : order.orderId());
        OrderAnalyticsEvent processed=processor.process(order);
        try {
            // Se espera el resultado para no confirmar el offset antes de publicar el evento derivado.
            kafka.send(analyticsTopic, order.orderId(), json.writeValueAsString(processed))
                .get(10, TimeUnit.SECONDS);
        } catch (Exception ex) {
            if (ex instanceof InterruptedException) Thread.currentThread().interrupt();
            throw new IllegalStateException("Fallo al publicar en el segundo topico", ex);
        }
        log.info("KAFKA procesado orderId={} -> {}", order.orderId(), analyticsTopic);
    }

    @KafkaListener(id = "pedidos360-audit", groupId = "pedidos360-audit",
        topics = "${pedidos360.kafka.topics.created}", concurrency = "3")
    public void audit(ConsumerRecord<String, String> record) {
        log.info("AUDIT Kafka partition={} offset={} key={}",
            record.partition(), record.offset(), record.key());
    }

    @KafkaListener(id = "pedidos360-analytics-view", groupId = "pedidos360-analytics-view",
        topics = "${pedidos360.kafka.topics.analytics}", concurrency = "3")
    public void receiveAnalytics(ConsumerRecord<String, String> record) {
        OrderAnalyticsEvent data;
        try { data=json.readValue(record.value(), OrderAnalyticsEvent.class); }
        catch (RuntimeException ex) { throw new IllegalArgumentException("JSON de analytics incorrecto", ex); }
        if (data == null || data.orderId() == null || data.customerName() == null)
            throw new IllegalArgumentException("Evento analytics incompleto");
        stats.increment(data.customerName());
        log.info("ANALYTICS Kafka partition={} offset={} orderId={}",
            record.partition(), record.offset(), data.orderId());
    }
}
