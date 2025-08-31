package com.example.core;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.dropwizard.lifecycle.Managed;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Properties;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;

public class OrderKafkaProducerManager implements Managed {

    private static final Logger LOGGER = LoggerFactory.getLogger(OrderKafkaProducerManager.class);

    private final String topic;
    private final KafkaProducer<String, String> producer;
    private final ObjectMapper mapper = new ObjectMapper();

    public OrderKafkaProducerManager(String topic, String bootstrapServers) {
        this.topic = topic;

        Properties properties = new Properties();
        properties.put("bootstrap.servers", bootstrapServers);
        properties.put("key.serializer", "org.apache.kafka.common.serialization.StringSerializer");
        properties.put("value.serializer", "org.apache.kafka.common.serialization.StringSerializer");
        // durability / safety
        properties.put("acks", "all");
        properties.put("enable.idempotence", "true"); // avoid duplicates on retries
        properties.put("retries", Integer.toString(Integer.MAX_VALUE));
        properties.put("max.in.flight.requests.per.connection", "1"); // safe ordering with idempotence
        producer = new KafkaProducer<>(properties);
    }

    @Override
    public void start() {
        LOGGER.info("Kafka producer started for topic: {}", topic);
    }

    @Override
    public void stop() {
        if (producer != null) {
            producer.close();
            LOGGER.info("Kafka producer stopped for topic: {}", topic);
        }
    }

    public CompletionStage<RecordMetadata> sendOrderAsync(Order order) {
        try {
            String value = mapper.writeValueAsString(order);
            ProducerRecord<String,String> producerRecord = new ProducerRecord<>(topic, order.getId(), value);

            CompletableFuture<RecordMetadata> completableFuture = new CompletableFuture<>();
            producer.send(producerRecord, (meta, exception) -> {
                if (exception != null) completableFuture.completeExceptionally(exception);
                else completableFuture.complete(meta);
            });

            LOGGER.info("Order event sent to topic {}: key={}, value={}", topic, order.getId(), value);
            return completableFuture;
        } catch (Exception ex) {
            LOGGER.error("Producer is not initialized. Cannot send event.", ex);
            CompletableFuture<RecordMetadata> completableFuture = new CompletableFuture<>();
            completableFuture.completeExceptionally(ex);
            return completableFuture;
        }
    }

    public String getTopic() {
        return topic;
    }
}
