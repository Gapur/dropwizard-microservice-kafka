package com.example;

import io.dropwizard.core.Application;
import io.dropwizard.core.setup.Bootstrap;
import io.dropwizard.core.setup.Environment;
import org.apache.kafka.clients.producer.KafkaProducer;

import java.util.Properties;

import com.example.resources.OrderResource;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class OrderServiceApplication extends Application<OrderServiceConfiguration> {

    private static final Logger LOGGER = LoggerFactory.getLogger(OrderServiceApplication.class);

    public static void main(final String[] args) throws Exception {
        new OrderServiceApplication().run(args);
    }

    @Override
    public String getName() {
        return "OrderService";
    }

    @Override
    public void initialize(final Bootstrap<OrderServiceConfiguration> bootstrap) {
        // TODO: application initialization
    }

    @Override
    public void run(final OrderServiceConfiguration configuration,
                    final Environment environment) {
        // Build Kafka producer properties
        Properties props = new Properties();
        props.put("bootstrap.servers", configuration.getKafkaConfig().getBootstrapServers());
        props.put("key.serializer", "org.apache.kafka.common.serialization.StringSerializer");
        props.put("value.serializer", "org.apache.kafka.common.serialization.StringSerializer");

        // Set up Kafka producer
        KafkaProducer<String, String> producer = new KafkaProducer<>(props);
        String topic = configuration.getKafkaConfig().getTopic();

        LOGGER.info("Registering order-service REST resources");
        // Register OrderResource
        environment.jersey().register(new OrderResource(producer, topic));
    }
}
