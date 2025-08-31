package com.example.resources;

import java.util.concurrent.CompletionStage;
import java.util.concurrent.ConcurrentHashMap;
import java.util.Map;

import com.example.core.Order;
import com.example.core.OrderKafkaProducerManager;

import jakarta.ws.rs.Consumes;
import jakarta.ws.rs.POST;
import jakarta.ws.rs.Path;
import jakarta.ws.rs.Produces;
import jakarta.ws.rs.core.MediaType;
import jakarta.ws.rs.core.Response;

@Path("/orders")
@Consumes(MediaType.APPLICATION_JSON)
@Produces(MediaType.APPLICATION_JSON)
public class OrderResource {

    private final OrderKafkaProducerManager orderKafkaProducerManager;
    private final Map<String, Order> orderStore = new ConcurrentHashMap<>();

    public OrderResource(OrderKafkaProducerManager orderKafkaProducerManager) {
        this.orderKafkaProducerManager = orderKafkaProducerManager;
    }

    @POST
    public CompletionStage<Response> createOrder(Order order) {
        // Save order to in-memory store
        orderStore.put(order.getId(), order);

        // Publish order event to Kafka using OrderKafkaProducerManager
        return orderKafkaProducerManager.sendOrderAsync(order)
                .thenApply(meta -> Response.accepted(order).build())
                .exceptionally(t -> {
                    orderStore.remove(order.getId()); // Rollback in case of failure
                    return Response.serverError().entity(t.getMessage()).build();
                });
    }
}
