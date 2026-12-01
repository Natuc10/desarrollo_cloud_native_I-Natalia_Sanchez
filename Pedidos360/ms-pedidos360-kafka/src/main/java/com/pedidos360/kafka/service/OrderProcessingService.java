package com.pedidos360.kafka.service;
import com.pedidos360.kafka.dto.OrderCreatedEvent;
import com.pedidos360.kafka.dto.OrderAnalyticsEvent;
import java.time.Instant;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import org.springframework.stereotype.Service;

/** Validación y lógica de negocio separadas de listeners Kafka. */
@Service
public class OrderProcessingService {
    private final ConcurrentHashMap<String, AtomicInteger> transientAttempts = new ConcurrentHashMap<>();

    public OrderAnalyticsEvent process(OrderCreatedEvent event) {
        if (event == null || blank(event.eventId()) || blank(event.orderId()) ||
                blank(event.customerName()) || event.occurredAt() == null) {
            throw new IllegalArgumentException("El evento de pedido tiene campos obligatorios ausentes");
        }
        if (event.total() != null && event.total().signum() < 0) {
            throw new IllegalArgumentException("El total del pedido no puede ser negativo");
        }
        String mode = event.failureMode() == null ? "OK" : event.failureMode();
        if (!mode.equals("OK") && !mode.equals("TEMPORAL") && !mode.equals("PERMANENTE")) {
            throw new IllegalArgumentException("Modo no soportado: " + mode);
        }
        if ("PERMANENTE".equals(mode)) throw new IllegalArgumentException("Error permanente simulado " + event.orderId());
        if ("TEMPORAL".equals(mode)) {
            int attempt = transientAttempts.computeIfAbsent(event.eventId(), unused -> new AtomicInteger()).incrementAndGet();
            if (attempt <= 2) throw new IllegalStateException("Error temporal simulado, intento " + attempt);
        }
        transientAttempts.remove(event.eventId());
        return new OrderAnalyticsEvent(event.eventId(), event.orderId(), event.customerName(),
                event.total(), "PROCESADO", Instant.now());
    }

    private static boolean blank(String value) { return value == null || value.isBlank(); }
}
