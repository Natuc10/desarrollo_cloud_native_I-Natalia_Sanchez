package com.pedidos360.kafka.dto;
import java.math.BigDecimal;
import java.time.Instant;
public record OrderCreatedEvent(String eventId, String orderId, String customerName,
    BigDecimal total, String failureMode, Instant occurredAt) {}
