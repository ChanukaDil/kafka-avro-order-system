package com.assignment.kafka.consumer;

import com.assignment.kafka.model.Order;
import com.assignment.kafka.producer.OrderProducer;
import com.assignment.kafka.service.AggregationService;
import com.assignment.kafka.service.RetryHandler;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Service;

import java.util.Random;

@Slf4j
@Service
public class OrderConsumer {

    private final AggregationService aggregationService;
    private final RetryHandler retryHandler;
    private final OrderProducer orderProducer;
    private final Random random = new Random();

    public OrderConsumer(AggregationService aggregationService,
                         RetryHandler retryHandler,
                         OrderProducer orderProducer) {
        this.aggregationService = aggregationService;
        this.retryHandler = retryHandler;
        this.orderProducer = orderProducer;
    }

    @KafkaListener(
            topics = "${app.kafka.topics.orders}",
            groupId = "${spring.kafka.consumer.group-id}",
            containerFactory = "kafkaListenerContainerFactory"
    )
    public void consumeOrder(ConsumerRecord<String, Order> record,
                             Acknowledgment acknowledgment) {
        Order order = record.value();
        log.info("Consumed order from main topic: ID={}, Product={}, Price={}",
                order.getOrderId(), order.getProduct(), order.getPrice());

        try {
            // Simulate random processing failure (20% chance)
            if (shouldSimulateFailure()) {
                throw new RuntimeException("Simulated temporary processing failure");
            }

            // Process the order - update aggregations
            processOrder(order);

            // Commit offset after successful processing
            acknowledgment.acknowledge();

            // Clear retry count on success
            retryHandler.clearRetryCount(order.getOrderId().toString());

        } catch (Exception e) {
            log.error("Error processing order {}: {}", order.getOrderId(), e.getMessage());

            // Send to retry topic for temporary failures
            if (retryHandler.shouldRetry(order.getOrderId().toString())) {
                log.warn("Sending order {} to retry topic", order.getOrderId());
                orderProducer.sendToRetryTopic(order);
            } else {
                log.error("Max retries exceeded for order {}. Sending to DLQ",
                        order.getOrderId());
                orderProducer.sendToDLQ(order, "Max retry attempts exceeded");
            }

            // Acknowledge to prevent infinite reprocessing
            acknowledgment.acknowledge();
        }
    }

    private void processOrder(Order order) {
        // Simulate some processing time
        try {
            Thread.sleep(100);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }

        // Update aggregations
        aggregationService.addOrder(
                order.getProduct().toString(),
                order.getPrice()
        );

        log.info("Successfully processed order: {}", order.getOrderId());
    }

    private boolean shouldSimulateFailure() {
        // 20% chance of failure for demonstration
        return random.nextInt(100) < 20;
    }
}