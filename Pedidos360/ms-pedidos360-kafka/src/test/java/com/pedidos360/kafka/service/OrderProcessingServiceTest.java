package com.pedidos360.kafka.service;

import com.pedidos360.kafka.dto.OrderCreatedEvent;
import java.math.BigDecimal;
import java.time.Instant;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

class OrderProcessingServiceTest {
    private final OrderProcessingService processor=new OrderProcessingService();
    private static OrderCreatedEvent order(String mode) {
        return new OrderCreatedEvent("event-1","ORD-1","Cliente Demo",BigDecimal.valueOf(9990),mode,Instant.now());
    }
    @Test void correctOrderIsProcessed() {
        assertEquals("PROCESADO", processor.process(order("OK")).state());
    }
    @Test void permanentErrorsAreRejected() {
        assertThrows(IllegalArgumentException.class, () -> processor.process(order("PERMANENTE")));
    }
    @Test void transientErrorsRecoverOnThirdAttempt() {
        assertThrows(IllegalStateException.class, () -> processor.process(order("TEMPORAL")));
        assertThrows(IllegalStateException.class, () -> processor.process(order("TEMPORAL")));
        assertEquals("PROCESADO", processor.process(order("TEMPORAL")).state());
    }
    @Test void negativeTotalsAreRejected() {
        var invalid=new OrderCreatedEvent("event-2","ORD-2","Demo",
            BigDecimal.valueOf(-1),"OK",Instant.now());
        assertThrows(IllegalArgumentException.class, () -> processor.process(invalid));
    }
}
