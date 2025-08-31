package com.example.resources;

import java.util.concurrent.ConcurrentHashMap;
import java.util.Map;

import com.example.core.Order;

import jakarta.ws.rs.Consumes;
import jakarta.ws.rs.POST;
import jakarta.ws.rs.Path;
import jakarta.ws.rs.Produces;
import jakarta.ws.rs.core.MediaType;
import jakarta.ws.rs.core.Response;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;

@Path("/orders")
@Consumes(MediaType.APPLICATION_JSON)
@Produces(MediaType.APPLICATION_JSON)
public class OrderResource {

    private final KafkaProducer<String, String> producer;
    private final String topic;
    private final Map<String, Order> orderStore = new ConcurrentHashMap<>();

    public OrderResource(KafkaProducer<String, String> producer, String topic) {
        this.producer = producer;
        this.topic = topic;
    }

    @POST
    public Response createOrder(Order order) {
        // Save order to in-memory store
        orderStore.put(order.getId(), order);
        // Publish order event to Kafka
        ProducerRecord<String, String> record = new ProducerRecord<>(topic, order.getId(), order.toJson());
        producer.send(record);
        return Response.ok(order).build();
    }
}
