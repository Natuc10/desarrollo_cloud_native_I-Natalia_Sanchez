package com.pedidos360.bff.controller;

import com.pedidos360.bff.messaging.OrderEventPublisher;
import com.pedidos360.bff.messaging.KafkaOrderPublisher;
import jakarta.validation.Valid;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.Pattern;
import jakarta.validation.constraints.DecimalMin;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.*;
import java.math.BigDecimal;

/** Las rutas siguen protegidas con Microsoft JWT por SecurityConfig. */
@RestController
@RequestMapping("/api/orders")
public class EventosPedidosController {
    private final OrderEventPublisher rabbitPublisher;
    private final KafkaOrderPublisher kafkaPublisher;

    public EventosPedidosController(OrderEventPublisher rabbitPublisher, KafkaOrderPublisher kafkaPublisher) {
        this.rabbitPublisher = rabbitPublisher;
        this.kafkaPublisher = kafkaPublisher;
    }

    public record OrdenEvento(
        @NotBlank @Pattern(regexp = "[A-Za-z0-9_-]{1,40}") String orderId,
        @NotBlank @Pattern(regexp = "[^|]{1,100}") String customerName,
        @Pattern(regexp = "OK|TEMPORAL|PERMANENTE") String failureMode,
        @DecimalMin("0.00") BigDecimal total
    ) {}

    /** Conserva la EV3: RabbitMQ nunca depende de que Kafka esté disponible. */
    @PostMapping("/events")
    @ResponseStatus(HttpStatus.ACCEPTED)
    public String publicar(@Valid @RequestBody OrdenEvento body) {
        String modo = body.failureMode() == null ? "OK" : body.failureMode();
        rabbitPublisher.publicar(body.orderId(), body.customerName(), modo);
        kafkaPublisher.publicarSinBloquearRabbit(body.orderId(), body.customerName(), modo, body.total());
        return "Pedido enviado a RabbitMQ; publicacion Kafka iniciada: " + body.orderId();
    }

    /** Permite demostrar Kafka por separado, siempre exigiendo un JWT válido. */
    @PostMapping("/kafka/events")
    @ResponseStatus(HttpStatus.ACCEPTED)
    public String publicarSoloKafka(@Valid @RequestBody OrdenEvento body) {
        String modo = body.failureMode() == null ? "OK" : body.failureMode();
        kafkaPublisher.publicar(body.orderId(), body.customerName(), modo, body.total());
        return "Publicacion Kafka iniciada: " + body.orderId();
    }
}
