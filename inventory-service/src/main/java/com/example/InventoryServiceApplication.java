package com.example;

import io.dropwizard.core.Application;
import io.dropwizard.core.setup.Bootstrap;
import io.dropwizard.core.setup.Environment;
import com.example.core.InventoryKafkaConsumerManager;

import java.util.concurrent.ConcurrentHashMap;
import java.util.Map;
import com.example.core.InventoryItem;
import com.example.resources.InventoryResource;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class InventoryServiceApplication extends Application<InventoryServiceConfiguration> {

    private static final Logger LOGGER = LoggerFactory.getLogger(InventoryServiceApplication.class);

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
        // In-memory inventory store
        Map<String, InventoryItem> inventoryStore = new ConcurrentHashMap<>();

        // Start Kafka consumer manager and register with Dropwizard lifecycle
        InventoryKafkaConsumerManager kafkaConsumerManager = new InventoryKafkaConsumerManager(configuration.getKafkaConfig(), inventoryStore);
        environment.lifecycle().manage(kafkaConsumerManager);

        LOGGER.info("Registering inventory-service REST resources");
        // Register InventoryResource to expose inventory via REST
        environment.jersey().register(new InventoryResource(inventoryStore));
    }
}
