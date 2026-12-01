package com.pedidos360.kafka.service;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.LongAdder;
import org.springframework.stereotype.Service;

/** Métricas en memoria de laboratorio; Kafka Streams mantiene el estado recuperable. */
@Service
public class OrderStatistics {
    private final LongAdder processed = new LongAdder();
    private final ConcurrentHashMap<String, LongAdder> perCustomer = new ConcurrentHashMap<>();
    public void increment(String customer) {
        processed.increment();
        perCustomer.computeIfAbsent(customer, k -> new LongAdder()).increment();
    }
    public Map<String, Object> snapshot() {
        Map<String, Long> counts = new TreeMap<>();
        perCustomer.forEach((k,v)->counts.put(k, v.longValue()));
        return Map.of("analyticsProcesados", processed.longValue(), "porCliente", counts,
            "nota", "Contadores temporales; ver consumer groups y offsets en Kafka UI");
    }
}
