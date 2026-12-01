package com.pedidos360.kafka.streams;

import java.time.Duration;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.kstream.Consumed;
import org.apache.kafka.streams.kstream.Grouped;
import org.apache.kafka.streams.kstream.Materialized;
import org.apache.kafka.streams.kstream.TimeWindows;
import org.apache.kafka.streams.kstream.Windowed;
import org.apache.kafka.streams.kstream.KStream;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.annotation.EnableKafkaStreams;
import tools.jackson.databind.json.JsonMapper;
import com.pedidos360.kafka.dto.OrderAnalyticsEvent;

/** Kafka Streams: state stores de conteos totales y ventanas tumbling de 5 minutos. */
@Configuration
@EnableKafkaStreams
public class OrderMetricsStreams {
    private static final Logger log=LoggerFactory.getLogger(OrderMetricsStreams.class);

    @Bean
    public KStream<String,String> orderMetricsTopology(StreamsBuilder builder, JsonMapper json,
        @Value("${pedidos360.kafka.topics.analytics}") String topic) {
        KStream<String,String> input=builder.stream(topic,Consumed.with(Serdes.String(),Serdes.String()));
        KStream<String,String> byCustomer=input
            .filter((key,payload)->payload!=null&&!payload.isBlank())
            .selectKey((orderId,payload)->customerFromJson(json,payload))
            .filter((customer,payload)->customer!=null&&!customer.isBlank());

        // Se guarda estado en RocksDB local y changelog Kafka; restaurable tras un reinicio.
        var grouped=byCustomer.groupByKey(Grouped.with(Serdes.String(),Serdes.String()));
        grouped.count(Materialized.as("pedidos-por-cliente-store"))
            .toStream().foreach((cliente,total)->
                log.info("STREAMS total cliente={} pedidos={}",cliente,total));

        grouped.windowedBy(TimeWindows.ofSizeWithNoGrace(Duration.ofMinutes(5)))
            .count(Materialized.as("pedidos-ventana-5min-store"))
            .toStream().foreach((ventana,total)->
                log.info("STREAMS ventana cliente={} desde={} hasta={} cantidad={}",
                    ventana.key(),ventana.window().startTime(),ventana.window().endTime(),total));
        return input;
    }
    private String customerFromJson(JsonMapper json,String payload) {
        try {
            OrderAnalyticsEvent event=json.readValue(payload,OrderAnalyticsEvent.class);
            return event==null?null:event.customerName();
        } catch (RuntimeException ex) {
            log.warn("STREAMS evento analytics sin formato esperado; ignorado: {}",ex.toString());
            return null;
        }
    }
}
