package com.pedidos360.kafka.controller;

import com.pedidos360.kafka.dto.OrderCreatedEvent;
import com.pedidos360.kafka.service.OrderStatistics;
import jakarta.validation.Valid;
import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.Pattern;
import java.math.BigDecimal;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.validation.annotation.Validated;
import org.springframework.web.bind.annotation.*;
import tools.jackson.databind.json.JsonMapper;

/** Endpoints de DEMO: servidor local 127.0.0.1, no exponer sin autenticación. */
@RestController
@Validated
@RequestMapping("/api/kafka")
public class KafkaDemoController {
    private final KafkaTemplate<String, String> template;
    private final JsonMapper json;
    private final OrderStatistics stats;
    private final String createdTopic;
    private final String loadTopic;

    public record DemoOrder(
        @NotBlank @Pattern(regexp="[A-Za-z0-9_-]{1,40}") String orderId,
        @NotBlank String customerName,
        BigDecimal total,
        @Pattern(regexp="OK|TEMPORAL|PERMANENTE") String failureMode
    ) {}

    public KafkaDemoController(KafkaTemplate<String,String> template, JsonMapper json,
        OrderStatistics stats,
        @Value("${pedidos360.kafka.topics.created}") String createdTopic,
        @Value("${pedidos360.kafka.topics.load}") String loadTopic) {
        this.template=template; this.json=json; this.stats=stats;
        this.createdTopic=createdTopic; this.loadTopic=loadTopic;
    }

    @PostMapping("/demo/orders")
    public Map<String,Object> publish(@Valid @RequestBody DemoOrder request) throws Exception {
        String mode=request.failureMode() == null ? "OK" : request.failureMode();
        OrderCreatedEvent event=new OrderCreatedEvent(UUID.randomUUID().toString(),
            request.orderId(), request.customerName(), request.total(), mode, Instant.now());
        var metadata=template.send(createdTopic, request.orderId(), json.writeValueAsString(event))
            .get(15, TimeUnit.SECONDS).getRecordMetadata();
        return Map.of("topic", metadata.topic(), "partition",metadata.partition(),
            "offset",metadata.offset(), "key", request.orderId(), "mode", mode);
    }

    @PostMapping("/demo/load")
    public Map<String,Object> load(@RequestParam(defaultValue="1000")
        @Min(1) @Max(10000) int count) throws Exception {
        long start=System.nanoTime();
        var sends=new ArrayList<CompletableFuture<?>>(count);
        for (int i=0; i<count; i++) {
            sends.add(template.send(loadTopic, "customer-" + (i%12),
                "Pedido-carga-" + i + "-" + UUID.randomUUID()));
        }
        CompletableFuture.allOf(sends.toArray(CompletableFuture[]::new)).get(120, TimeUnit.SECONDS);
        long elapsed=Math.max(1L, TimeUnit.NANOSECONDS.toMillis(System.nanoTime()-start));
        return Map.of("topic",loadTopic,"confirmados", count,"duracionMs",elapsed,
            "mensajesPorSegundo",Math.round(count*1000.0/elapsed),
            "consumerGroup","pedidos360-slow-demo");
    }

    @GetMapping("/estado")
    public Map<String,Object> status() { return stats.snapshot(); }
}
