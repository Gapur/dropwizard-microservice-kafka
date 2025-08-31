package com.example.resources;

import java.util.concurrent.ConcurrentHashMap;
import java.util.Map;

import com.example.core.Order;
import com.example.core.OrderProducer;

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

    private final OrderProducer orderProducer;
    private final Map<String, Order> orderStore = new ConcurrentHashMap<>();

    public OrderResource(OrderProducer orderProducer) {
        this.orderProducer = orderProducer;
    }

    @POST
    public Response createOrder(Order order) {
        // Save order to in-memory store
        orderStore.put(order.getId(), order);
        // Publish order event to Kafka using OrderProducer
        orderProducer.sendOrderEvent(order.getId(), order.toJson());
        return Response.ok(order).build();
    }
}
