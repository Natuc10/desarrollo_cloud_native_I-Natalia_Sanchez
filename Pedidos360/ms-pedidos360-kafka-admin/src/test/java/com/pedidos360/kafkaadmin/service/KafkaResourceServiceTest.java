package com.pedidos360.kafkaadmin.service;

import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

class KafkaResourceServiceTest {
    private final KafkaResourceService service = new KafkaResourceService("localhost:9092");

    @Test
    void cannotDeleteBusinessTopics() {
        assertThrows(IllegalArgumentException.class,
            () -> service.delete("pedidos360.orders.created"));
    }

    @Test
    void cannotCreateTopicOutsideDemoNamespace() {
        assertThrows(IllegalArgumentException.class,
            () -> service.create("pedidos360.orders.created", 3, 3, 300000, "delete"));
    }

    @Test
    void invalidTopicConfigurationIsRejectedBeforeConnecting() {
        assertThrows(IllegalArgumentException.class,
            () -> service.setConfig("demo.pedidos", "unclean.leader.election.enable", "true"));
    }

    @Test
    void partitionCountHasBoundaries() {
        assertThrows(IllegalArgumentException.class,
            () -> service.increasePartitions("demo.pedidos", 1000));
    }
}
