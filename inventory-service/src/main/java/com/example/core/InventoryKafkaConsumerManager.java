package com.example.core;

import com.example.InventoryServiceConfiguration;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.dropwizard.lifecycle.Managed;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Collections;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicBoolean;

public class InventoryKafkaConsumerManager implements Managed {

    private static final Logger LOGGER = LoggerFactory.getLogger(InventoryKafkaConsumerManager.class);
    private final Map<String, InventoryItem> inventoryStore;
    private final KafkaConsumer <String, String> kafkaConsumer;
    private final ExecutorService executorService = Executors.newSingleThreadExecutor();
    private final AtomicBoolean running = new AtomicBoolean(true);
    private final ObjectMapper objectMapper = new ObjectMapper();

    public InventoryKafkaConsumerManager(InventoryServiceConfiguration.KafkaConfig kafkaConfig,
                                         Map<String, InventoryItem> inventoryStore) {
        this.inventoryStore = inventoryStore;

        Properties properties = new Properties();
        properties.put("bootstrap.servers", kafkaConfig.getBootstrapServers());
        properties.put("group.id", kafkaConfig.getGroupId());
        properties.put("key.deserializer", "org.apache.kafka.common.serialization.StringDeserializer");
        properties.put("value.deserializer", "org.apache.kafka.common.serialization.StringDeserializer");
        properties.put("auto.offset.reset", "earliest");
        kafkaConsumer = new KafkaConsumer<>(properties);
        kafkaConsumer.subscribe(Collections.singletonList(kafkaConfig.getTopic()));
    }

    private void processOrderRecord(ConsumerRecord<String, String> orderRecord, ObjectMapper objectMapper) {
        try {
            Order order = objectMapper.readValue(orderRecord.value(), Order.class);
            inventoryStore.compute(order.getItem(), (k, inventoryItem) -> {
                if (inventoryItem == null) {
                    inventoryItem = new InventoryItem(order.getItem(), 100);
                }
                inventoryItem.setQuantity(inventoryItem.getQuantity() - order.getQuantity());

                LOGGER.info("Processed order: {} item: {}", order.getId(), order.getItem());

                return inventoryItem;
            });
        } catch (Exception e) {
            LOGGER.error("Failed to process order event: {}", orderRecord.value(), e);
        }
    }

    @Override
    public void start() {
        executorService.submit(() -> {
            try {
                while (running.get()) {
                    ConsumerRecords<String, String> records = kafkaConsumer.poll(java.time.Duration.ofMillis(100));
                    for (ConsumerRecord<String, String> orderRecord : records) {
                        processOrderRecord(orderRecord, objectMapper);
                    }
                }
            } catch (Exception e) {
                LOGGER.error("Inventory kafka consumer thread error", e);
            } finally {
                kafkaConsumer.close();
            }
        });
    }

    @Override
    public void stop() {
        running.set(false);
        executorService.shutdownNow();
    }
}
