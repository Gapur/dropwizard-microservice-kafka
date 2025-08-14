package com.example;

import io.dropwizard.core.Application;
import io.dropwizard.core.setup.Bootstrap;
import io.dropwizard.core.setup.Environment;

public class OrderServiceApplication extends Application<OrderServiceConfiguration> {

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
        // TODO: implement application
    }

}
