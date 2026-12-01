package com.pedidos360.kafkaadmin.controller;

import com.pedidos360.kafkaadmin.service.KafkaResourceService;
import jakarta.validation.Valid;
import jakarta.validation.constraints.*;
import java.util.*;
import org.springframework.web.bind.annotation.*;

/** LOCAL ONLY: no authentication, bind server to 127.0.0.1. */
@RestController
@RequestMapping("/api/kafka/admin")
public class KafkaAdminController {
    private final KafkaResourceService service;
    public KafkaAdminController(KafkaResourceService service) {this.service=service;}

    public record CreateTopic(
        @NotBlank String name,
        @Min(1) @Max(12) int partitions,
        @Min(1) @Max(3) int replicationFactor,
        @Min(60000) @Max(604800000) long retentionMs,
        @NotBlank String cleanupPolicy) {}
    public record PartitionUpdate(@Min(1) @Max(12) int partitions) {}
    public record ConfigUpdate(@NotBlank String key,@NotBlank String value) {}

    @GetMapping("/topics")
    public Set<String> topics() throws Exception { return service.topics(); }

    @GetMapping("/topics/{name:.+}")
    public Map<String,Object> topic(@PathVariable String name) throws Exception {
        return service.describe(name);
    }
    @PostMapping("/topics")
    public Map<String,Object> create(@Valid @RequestBody CreateTopic body) throws Exception {
        return service.create(body.name(),body.partitions(),body.replicationFactor(),
            body.retentionMs(),body.cleanupPolicy());
    }
    @PatchMapping("/topics/{name:.+}/partitions")
    public Map<String,Object> partitions(@PathVariable String name,
        @Valid @RequestBody PartitionUpdate body) throws Exception {
        return service.increasePartitions(name,body.partitions());
    }
    @PatchMapping("/topics/{name:.+}/config")
    public Map<String,Object> config(@PathVariable String name,
        @Valid @RequestBody ConfigUpdate body) throws Exception {
        return service.setConfig(name,body.key(),body.value());
    }
    @DeleteMapping("/topics/{name:.+}")
    public Map<String,String> delete(@PathVariable String name) throws Exception {return service.delete(name);}

    @GetMapping("/groups")
    public List<String> groups() throws Exception { return service.groups(); }
    @GetMapping("/groups/{group:.+}/offsets")
    public Map<String,Object> offsets(@PathVariable String group) throws Exception {
        return service.groupOffsets(group);
    }
}
