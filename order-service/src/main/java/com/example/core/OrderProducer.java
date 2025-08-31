package com.example.core;

import io.dropwizard.lifecycle.Managed;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Properties;

public class OrderProducer implements Managed {
    private static final Logger LOGGER = LoggerFactory.getLogger(OrderProducer.class);
    private final String topic;
    private KafkaProducer<String, String> producer;

    public OrderProducer(String topic, String bootstrapServers) {
        this.topic = topic;
        // Build Kafka producer properties
        Properties properties = new Properties();
        properties.put("bootstrap.servers", bootstrapServers);
        properties.put("key.serializer", "org.apache.kafka.common.serialization.StringSerializer");
        properties.put("value.serializer", "org.apache.kafka.common.serialization.StringSerializer");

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

    public void sendOrderEvent(String key, String value) {
        if (producer != null) {
            producer.send(new ProducerRecord<>(topic, key, value));
            LOGGER.info("Order event sent to topic {}: key={}, value={}", topic, key, value);
        } else {
            LOGGER.error("Producer is not initialized. Cannot send event.");
        }
    }

    public String getTopic() {
        return topic;
    }
}

