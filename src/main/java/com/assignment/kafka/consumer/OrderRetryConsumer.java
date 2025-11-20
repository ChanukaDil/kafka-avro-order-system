package com.assignment.kafka.consumer;

import com.assignment.kafka.model.Order;
import com.assignment.kafka.producer.OrderProducer;
import com.assignment.kafka.service.AggregationService;
import com.assignment.kafka.service.RetryHandler;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Service;

import java.util.Random;

@Slf4j
@Service
public class OrderRetryConsumer {

    private final AggregationService aggregationService;
    private final RetryHandler retryHandler;
    private final OrderProducer orderProducer;
    private final Random random = new Random();

    @Value("${app.kafka.retry.backoff-interval}")
    private long backoffInterval;

    public OrderRetryConsumer(AggregationService aggregationService,
                              RetryHandler retryHandler,
                              OrderProducer orderProducer) {
        this.aggregationService = aggregationService;
        this.retryHandler = retryHandler;
        this.orderProducer = orderProducer;
    }

    @KafkaListener(
            topics = "${app.kafka.topics.orders-retry}",
            groupId = "retry-consumer-group",
            containerFactory = "retryKafkaListenerContainerFactory"
    )
    public void consumeRetryOrder(ConsumerRecord<String, Order> record,
                                  Acknowledgment acknowledgment) {
        Order order = record.value();
        int retryCount = retryHandler.getRetryCount(order.getOrderId().toString());

        log.info("Processing retry order: ID={}, Retry Attempt={}",
                order.getOrderId(), retryCount);

        try {
            // Apply exponential backoff
            Thread.sleep(backoffInterval * retryCount);

            // Simulate retry with reduced failure rate (10% chance)
            if (shouldSimulateRetryFailure()) {
                throw new RuntimeException("Retry processing failed");
            }

            // Process the order
            processRetryOrder(order);

            // Acknowledge successful processing
            acknowledgment.acknowledge();

            // Clear retry count
            retryHandler.clearRetryCount(order.getOrderId().toString());

            log.info("Successfully processed retry order: {}", order.getOrderId());

        } catch (Exception e) {
            log.error("Retry failed for order {}: {}", order.getOrderId(), e.getMessage());

            if (retryHandler.hasExceededMaxRetries(order.getOrderId().toString())) {
                log.error("Max retries exceeded. Sending order {} to DLQ",
                        order.getOrderId());
                orderProducer.sendToDLQ(order,
                        "Failed after " + retryCount + " retry attempts: " + e.getMessage());
                retryHandler.clearRetryCount(order.getOrderId().toString());
            }

            // Acknowledge to prevent reprocessing
            acknowledgment.acknowledge();
        }
    }

    private void processRetryOrder(Order order) {
        aggregationService.addOrder(
                order.getProduct().toString(),
                order.getPrice()
        );
    }

    private boolean shouldSimulateRetryFailure() {
        // 10% chance of failure on retry
        return random.nextInt(100) < 10;
    }
}