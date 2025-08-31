package com.example;

import io.dropwizard.core.Application;
import io.dropwizard.core.setup.Bootstrap;
import io.dropwizard.core.setup.Environment;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.ConsumerRecord;

import java.util.Properties;
import java.util.Collections;
import java.util.concurrent.ConcurrentHashMap;
import java.util.Map;
import com.example.core.InventoryItem;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.example.core.Order;
import com.example.resources.InventoryResource;

public class InventoryServiceApplication extends Application<InventoryServiceConfiguration> {

    public static void main(final String[] args) throws Exception {
        new InventoryServiceApplication().run(args);
    }

    @Override
    public String getName() {
        return "InventoryService";
    }

    @Override
    public void initialize(final Bootstrap<InventoryServiceConfiguration> bootstrap) {
        // TODO: application initialization
    }

    @Override
    public void run(final InventoryServiceConfiguration configuration,
                    final Environment environment) {
        // Build Kafka consumer properties
        Properties properties = new Properties();
        properties.put("bootstrap.servers", configuration.getKafkaConfig().getBootstrapServers());
        properties.put("group.id", configuration.getKafkaConfig().getGroupId());
        properties.put("key.deserializer", "org.apache.kafka.common.serialization.StringDeserializer");
        properties.put("value.deserializer", "org.apache.kafka.common.serialization.StringDeserializer");
        properties.put("auto.offset.reset", "earliest");

        // Set up Kafka consumer
        KafkaConsumer<String, String> consumer = new KafkaConsumer<>(properties);
        consumer.subscribe(Collections.singletonList(configuration.getKafkaConfig().getTopic()));

        // In-memory inventory store
        Map<String, InventoryItem> inventoryStore = new ConcurrentHashMap<>();
        ObjectMapper objectMapper = new ObjectMapper();

        // Start background thread to poll Kafka
        Thread consumerThread = new Thread(() -> {
            while (!Thread.currentThread().isInterrupted()) {
                ConsumerRecords<String, String> records = consumer.poll(java.time.Duration.ofMillis(100));
                for (ConsumerRecord<String, String> record : records) {
                    try {
                        Order order = objectMapper.readValue(record.value(), Order.class);
                        // Update inventory
                        inventoryStore.compute(order.getItem(), (k, v) -> {
                            if (v == null) v = new InventoryItem(order.getItem(), 100); // default stock
                            v.setQuantity(v.getQuantity() - order.getQuantity());
                            return v;
                        });
                    } catch (Exception e) {
                        // Log and skip malformed messages
                        e.printStackTrace();
                    }
                }
            }
            consumer.close();
        });
        consumerThread.setDaemon(true);
        consumerThread.start();

        // Register shutdown hook for graceful stop
        environment.lifecycle().addServerLifecycleListener(server -> {
            Runtime.getRuntime().addShutdownHook(new Thread(() -> {
                consumerThread.interrupt();
            }));
        });

        // Register InventoryResource to expose inventory via REST
        environment.jersey().register(new InventoryResource(inventoryStore));
    }
}
