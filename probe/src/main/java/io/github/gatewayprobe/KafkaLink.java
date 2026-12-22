package io.github.gatewayprobe;

import com.fasterxml.jackson.databind.JsonNode;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.PartitionInfo;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.WakeupException;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;

/** Kafka consumers and producer for one scenario. Reads without a consumer group, so it never disturbs real ones. */
final class KafkaLink implements AutoCloseable {
    private final JsonNode config;
    private final Timeline timeline;
    private final Map<String, Recorder> recorders = new HashMap<>();
    private final List<KafkaConsumer<String, String>> consumers = new ArrayList<>();
    private final List<Thread> threads = new ArrayList<>();
    private KafkaProducer<String, String> producer;

    KafkaLink(JsonNode config, Timeline timeline) {
        this.config = config;
        this.timeline = timeline;
    }

    /** Starts recording from the current end of the topic. */
    void subscribe(String topic) {
        if (recorders.containsKey(topic)) {
            return;
        }
        Properties props = properties();
        props.put("enable.auto.commit", "false");
        props.put("allow.auto.create.topics", "false");
        KafkaConsumer<String, String> consumer;
        try {
            consumer = new KafkaConsumer<>(props, new StringDeserializer(), new StringDeserializer());
        } catch (KafkaException e) {
            throw unreachable(e);
        }
        consumers.add(consumer);
        try {
            List<PartitionInfo> partitions = consumer.partitionsFor(topic, Duration.ofSeconds(10));
            if (partitions == null || partitions.isEmpty()) {
                throw new ProbeException("Kafka topic '" + topic + "' does not exist");
            }
            List<TopicPartition> assigned =
                    partitions.stream().map(p -> new TopicPartition(topic, p.partition())).toList();
            consumer.assign(assigned);
            consumer.seekToEnd(assigned);
            assigned.forEach(consumer::position); // seekToEnd is lazy; this fixes the offset now.
        } catch (KafkaException e) {
            throw unreachable(e);
        }
        Recorder recorder = new Recorder();
        recorders.put(topic, recorder);
        Thread thread = new Thread(() -> poll(consumer, recorder), "gatewayprobe-kafka-" + topic);
        thread.setDaemon(true);
        thread.start();
        threads.add(thread);
    }

    Recorder recorder(String topic) {
        return recorders.get(topic);
    }

    java.util.Collection<Recorder> recorders() {
        return recorders.values();
    }

    void publish(String topic, String key, String payload) {
        try {
            if (producer == null) {
                Properties props = properties();
                props.put("max.block.ms", "10000");
                producer = new KafkaProducer<>(props, new StringSerializer(), new StringSerializer());
            }
            timeline.add("kafka →", topic + " " + payload);
            producer.send(new ProducerRecord<>(topic, key, payload)).get(10, TimeUnit.SECONDS);
        } catch (Exception e) {
            throw new ProbeException("Cannot publish to Kafka topic '" + topic + "': " + e.getMessage(), e);
        }
    }

    private void poll(KafkaConsumer<String, String> consumer, Recorder recorder) {
        try {
            while (true) {
                for (ConsumerRecord<String, String> record : consumer.poll(Duration.ofMillis(200))) {
                    String text = record.value() == null ? "null" : record.value();
                    timeline.add("kafka ←", record.topic() + " " + text);
                    recorder.add(record.topic(), text);
                }
            }
        } catch (WakeupException e) {
            // close() was called.
        } catch (RuntimeException e) {
            recorder.fail(new ProbeException("Kafka consumer stopped: " + e.getMessage(), e));
        }
    }

    /** {@code bootstrap} plus any Kafka client setting under {@code properties}, such as SASL or TLS. */
    private Properties properties() {
        Properties props = new Properties();
        props.put("bootstrap.servers", config.path("bootstrap").asText());
        config.path("properties").fields().forEachRemaining(e -> props.put(e.getKey(), e.getValue().asText()));
        return props;
    }

    private ProbeException unreachable(KafkaException e) {
        return new ProbeException("Cannot read from Kafka at " + config.path("bootstrap").asText() + ": "
                + e.getMessage(), e);
    }

    @Override
    public void close() {
        consumers.forEach(KafkaConsumer::wakeup);
        for (Thread thread : threads) {
            try {
                thread.join(5_000);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
        for (KafkaConsumer<String, String> consumer : consumers) {
            try {
                consumer.close();
            } catch (RuntimeException e) {
                // Nothing left to release.
            }
        }
        if (producer != null) {
            producer.close(Duration.ofSeconds(5));
        }
    }
}
