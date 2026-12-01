package com.pedidos360.kafka.listener;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
/** Logs de DLT: lectura no borra el evento del topic (retención Kafka). */
@Component
public class KafkaDeadLetterLogger {
 private static final Logger log=LoggerFactory.getLogger(KafkaDeadLetterLogger.class);
 @KafkaListener(groupId="pedidos360-dlt-observer",topics={
  "${pedidos360.kafka.topics.created}.DLT",
  "${pedidos360.kafka.topics.analytics}.DLT",
  "${pedidos360.kafka.topics.load}.DLT"})
 public void observe(ConsumerRecord<String,String> record) {
   log.error("KAFKA DLT topic={} partition={} offset={} key={} payload={}",
      record.topic(),record.partition(),record.offset(),record.key(),record.value());
 }
}
