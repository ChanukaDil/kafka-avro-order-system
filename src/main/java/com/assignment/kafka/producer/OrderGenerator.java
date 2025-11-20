package com.assignment.kafka.producer;

import com.assignment.kafka.model.Order;
import lombok.extern.slf4j.Slf4j;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.util.Random;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;

@Slf4j
@Component
public class OrderGenerator {

    private final OrderProducer orderProducer;
    private final Random random = new Random();
    private final AtomicInteger orderCounter = new AtomicInteger(1000);

    private final String[] products = {
            "Laptop", "Smartphone", "Tablet", "Headphones", "Monitor",
            "Keyboard", "Mouse", "Webcam", "Speaker", "Charger"
    };

    public OrderGenerator(OrderProducer orderProducer) {
        this.orderProducer = orderProducer;
    }

    @Scheduled(fixedDelay = 3000) // Generate order every 3 seconds
    public void generateAndSendOrder() {
        Order order = Order.newBuilder()
                .setOrderId(String.valueOf(orderCounter.incrementAndGet()))
                .setProduct(products[random.nextInt(products.length)])
                .setPrice(generateRandomPrice())
                .setTimestamp(System.currentTimeMillis())
                .build();

        log.info("Generated order: ID={}, Product={}, Price={}",
                order.getOrderId(), order.getProduct(), order.getPrice());

        orderProducer.sendOrder(order);
    }

    private float generateRandomPrice() {
        // Generate price between 10.00 and 999.99
        return 10.0f + random.nextFloat() * 990.0f;
    }
}