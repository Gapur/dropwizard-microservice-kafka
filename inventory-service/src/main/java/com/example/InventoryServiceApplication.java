package com.example;

import io.dropwizard.core.Application;
import io.dropwizard.core.setup.Bootstrap;
import io.dropwizard.core.setup.Environment;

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
        // TODO: implement application
    }

}
