package com.pedidos360.kafka.dto;
import java.math.BigDecimal;
import java.time.Instant;
public record OrderAnalyticsEvent(String eventId, String orderId, String customerName,
    BigDecimal total, String state, Instant processedAt) {}
