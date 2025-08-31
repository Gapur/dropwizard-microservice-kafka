package com.example;

import io.dropwizard.core.Application;
import io.dropwizard.core.setup.Bootstrap;
import io.dropwizard.core.setup.Environment;

import com.example.core.OrderProducer;
import com.example.resources.OrderResource;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Properties;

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
        OrderProducer orderProducer = new OrderProducer(configuration.getKafkaConfig().getTopic(), configuration.getKafkaConfig().getBootstrapServers());
        environment.lifecycle().manage(orderProducer);

        LOGGER.info("Registering order-service REST resources");
        // Register OrderResource
        environment.jersey().register(new OrderResource(orderProducer));
    }
}
