package io.github.chirag2120787.eventdriven.messaging.testing;

import io.github.chirag2120787.eventdriven.contracts.EventHeaders;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ExecutionException;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;

/** Plays the role of the other service in integration tests: sends events and reads topics. */
public class KafkaTestClient implements AutoCloseable {

    private static final Duration DEFAULT_TIMEOUT = Duration.ofSeconds(30);

    private final String bootstrapServers;
    private final KafkaProducer<String, String> producer;

    public KafkaTestClient(String bootstrapServers) {
        this.bootstrapServers = bootstrapServers;
        this.producer = new KafkaProducer<>(Map.of(
                ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers,
                ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class,
                ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class));
    }

    /** Sends a well-formed event the way the outbox relay would. */
    public void sendEvent(String topic, String key, String eventType, UUID messageId, String payload) {
        ProducerRecord<String, String> record = new ProducerRecord<>(topic, key, payload);
        record.headers()
                .add(EventHeaders.MESSAGE_ID, messageId.toString().getBytes(StandardCharsets.UTF_8))
                .add(EventHeaders.EVENT_TYPE, eventType.getBytes(StandardCharsets.UTF_8));
        send(record);
    }

    /** Sends a record without any envelope headers, e.g. to provoke dead-lettering. */
    public void sendRaw(String topic, String key, String payload) {
        send(new ProducerRecord<>(topic, key, payload));
    }

    /** Waits until at least one record with the key shows up on the topic and returns the first. */
    public ConsumerRecord<String, String> awaitRecord(String topic, String key) {
        List<ConsumerRecord<String, String>> records = readRecords(topic, key, DEFAULT_TIMEOUT, true);
        if (records.isEmpty()) {
            throw new AssertionError("No record with key " + key + " on " + topic + " within " + DEFAULT_TIMEOUT);
        }
        return records.getFirst();
    }

    /** Collects every record with the key that appears on the topic within the window. */
    public List<ConsumerRecord<String, String>> recordsWithin(String topic, String key, Duration window) {
        return readRecords(topic, key, window, false);
    }

    private List<ConsumerRecord<String, String>> readRecords(
            String topic, String key, Duration timeout, boolean stopAtFirst) {
        List<ConsumerRecord<String, String>> matches = new ArrayList<>();
        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(Map.of(
                ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers,
                ConsumerConfig.GROUP_ID_CONFIG, "test-" + UUID.randomUUID(),
                ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest",
                ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class,
                ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class))) {
            consumer.subscribe(List.of(topic));
            Instant deadline = Instant.now().plus(timeout);
            while (Instant.now().isBefore(deadline)) {
                for (ConsumerRecord<String, String> record : consumer.poll(Duration.ofMillis(200))) {
                    if (key.equals(record.key())) {
                        matches.add(record);
                    }
                }
                if (stopAtFirst && !matches.isEmpty()) {
                    break;
                }
            }
        }
        return matches;
    }

    public static String header(ConsumerRecord<?, ?> record, String name) {
        var header = record.headers().lastHeader(name);
        return header == null ? null : new String(header.value(), StandardCharsets.UTF_8);
    }

    private void send(ProducerRecord<String, String> record) {
        try {
            producer.send(record).get();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(e);
        } catch (ExecutionException e) {
            throw new IllegalStateException("Sending test record failed", e);
        }
    }

    @Override
    public void close() {
        producer.close();
    }
}
