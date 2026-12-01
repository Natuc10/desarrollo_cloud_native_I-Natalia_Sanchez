package com.pedidos360.kafkaadmin.service;

import java.time.Duration;
import java.util.*;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.admin.*;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.config.ConfigResource;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

/** Administration for a LOCAL LAB. Read all resources; mutate only demo.* topics. */
@Service
public class KafkaResourceService {
    private final String bootstrap;
    public KafkaResourceService(@Value("${spring.kafka.bootstrap-servers}") String bootstrap) {
        this.bootstrap=bootstrap;
    }
    private AdminClient client() {
        return AdminClient.create(Map.of(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap,
            AdminClientConfig.REQUEST_TIMEOUT_MS_CONFIG, "8000",
            AdminClientConfig.DEFAULT_API_TIMEOUT_MS_CONFIG, "12000"));
    }
    private static void requireDemo(String topic) {
        if (topic == null || !topic.matches("demo\\.[a-zA-Z][a-zA-Z0-9._-]{1,60}")) {
            throw new IllegalArgumentException("Para modificar/eliminar tópicos use el prefijo demo. (p. ej. demo.pedidos)");
        }
    }
    public Set<String> topics() throws Exception {
        try (AdminClient admin=client()) { return new TreeSet<>(admin.listTopics().names().get(12, TimeUnit.SECONDS)); }
    }
    public Map<String,Object> describe(String topic) throws Exception {
        try (AdminClient admin=client()) {
            TopicDescription d=admin.describeTopics(List.of(topic)).allTopicNames().get(12,TimeUnit.SECONDS).get(topic);
            ConfigResource resource=new ConfigResource(ConfigResource.Type.TOPIC,topic);
            Config c=admin.describeConfigs(List.of(resource)).all().get(12,TimeUnit.SECONDS).get(resource);
            Map<String,String> configs=new TreeMap<>();
            for (String key: List.of("retention.ms","retention.bytes","cleanup.policy","min.insync.replicas")) {
                ConfigEntry entry=c.get(key);
                if(entry!=null) configs.put(key,entry.value());
            }
            List<Map<String,Object>> partitions=new ArrayList<>();
            for (var p : d.partitions()) {
                partitions.add(Map.of("id",p.partition(),"leader",p.leader().id(),
                    "replicas",p.replicas().stream().map(n->n.id()).toList(),
                    "inSyncReplicas",p.isr().stream().map(n->n.id()).toList()));
            }
            return Map.of("name",topic,"partitions",partitions,"configs",configs);
        }
    }
    public Map<String,Object> create(String topic,int partitions,int replication,long retentionMs,
        String cleanup) throws Exception {
        requireDemo(topic);
        if(partitions<1||partitions>12||replication<1||replication>3||
            retentionMs<60000||retentionMs>604800000||
            !List.of("delete","compact").contains(cleanup)) {
            throw new IllegalArgumentException("Parámetros fuera del rango permitido");
        }
        NewTopic newTopic=new NewTopic(topic,partitions,(short)replication);
        newTopic.configs(Map.of("retention.ms",Long.toString(retentionMs),"cleanup.policy",cleanup));
        try(AdminClient admin=client()) {
            admin.createTopics(List.of(newTopic)).all().get(12,TimeUnit.SECONDS);
        }
        return describe(topic);
    }
    public Map<String,Object> increasePartitions(String topic,int count) throws Exception {
        requireDemo(topic);
        if(count<1||count>12) throw new IllegalArgumentException("partitions debe estar entre 1 y 12");
        try(AdminClient admin=client()) {
            admin.createPartitions(Map.of(topic,NewPartitions.increaseTo(count))).all().get(12,TimeUnit.SECONDS);
        }
        return describe(topic);
    }
    public Map<String,Object> setConfig(String topic,String key,String value) throws Exception {
        requireDemo(topic);
        if(!List.of("retention.ms","retention.bytes","cleanup.policy").contains(key))
            throw new IllegalArgumentException("Sólo retention.ms, retention.bytes y cleanup.policy son editables");
        if("cleanup.policy".equals(key)) {
            if(!List.of("delete","compact").contains(value)) throw new IllegalArgumentException("cleanup.policy inválida");
        } else {
            long n;
            try { n=Long.parseLong(value); } catch (NumberFormatException ex) { throw new IllegalArgumentException("Valor numérico inválido"); }
            if("retention.ms".equals(key)&&(n<60000||n>604800000)) throw new IllegalArgumentException("retention.ms fuera de rango");
            if("retention.bytes".equals(key)&&(n<1048576||n>1073741824)) throw new IllegalArgumentException("retention.bytes fuera de rango");
        }
        ConfigResource resource=new ConfigResource(ConfigResource.Type.TOPIC,topic);
        AlterConfigOp op=new AlterConfigOp(new ConfigEntry(key,value),AlterConfigOp.OpType.SET);
        try(AdminClient admin=client()) {
            admin.incrementalAlterConfigs(Map.of(resource,List.of(op))).all().get(12,TimeUnit.SECONDS);
        }
        return describe(topic);
    }
    public Map<String,String> delete(String topic) throws Exception {
        requireDemo(topic);
        try(AdminClient admin=client()) { admin.deleteTopics(List.of(topic)).all().get(12,TimeUnit.SECONDS); }
        return Map.of("deleted",topic);
    }
    public List<String> groups() throws Exception {
        try(AdminClient admin=client()) {
            return admin.listConsumerGroups().all().get(12,TimeUnit.SECONDS).stream()
                .map(ConsumerGroupListing::groupId).sorted().toList();
        }
    }
    public Map<String,Object> groupOffsets(String group) throws Exception {
        if(group==null||group.isBlank()||group.length()>150) throw new IllegalArgumentException("Grupo inválido");
        try(AdminClient admin=client()) {
            var offsets=admin.listConsumerGroupOffsets(group).partitionsToOffsetAndMetadata().get(12,TimeUnit.SECONDS);
            List<Map<String,Object>> rows=new ArrayList<>();
            offsets.forEach((p,o)->rows.add(Map.of("topic",p.topic(),"partition",p.partition(),"committedOffset",o.offset())));
            rows.sort(Comparator.comparing(x->x.get("topic").toString()+":"+x.get("partition")));
            return Map.of("group",group,"offsets",rows);
        }
    }
}
