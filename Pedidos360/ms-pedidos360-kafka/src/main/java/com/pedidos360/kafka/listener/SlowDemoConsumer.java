package com.pedidos360.kafka.listener;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

/** Un consumidor intencionadamente lento para exhibir consumer lag, solo en topic de pruebas. */
@Component
public class SlowDemoConsumer {
    @KafkaListener(id = "pedidos360-slow-demo", groupId = "pedidos360-slow-demo",
       topics = "${pedidos360.kafka.topics.load}", concurrency = "3")
    public void consume(ConsumerRecord<String, String> record) {
        try { Thread.sleep(10L); }
        catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Consumidor interrumpido", ex);
        }
    }
}
