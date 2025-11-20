package com.assignment.kafka.producer;

import com.assignment.kafka.model.Order;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Service;

import java.util.concurrent.CompletableFuture;

@Slf4j
@Service
public class OrderProducer {

    private final KafkaTemplate<String, Object> kafkaTemplate;

    @Value("${app.kafka.topics.orders}")
    private String ordersTopic;

    public OrderProducer(KafkaTemplate<String, Object> kafkaTemplate) {
        this.kafkaTemplate = kafkaTemplate;
    }

    public void sendOrder(Order order) {
        log.info("Sending order to Kafka: {}", order);

        CompletableFuture<SendResult<String, Object>> future =
                kafkaTemplate.send(ordersTopic, order.getOrderId().toString(), order);

        future.whenComplete((result, ex) -> {
            if (ex == null) {
                log.info("Successfully sent order [{}] with offset [{}]",
                        order.getOrderId(),
                        result.getRecordMetadata().offset());
            } else {
                log.error("Failed to send order [{}]: {}",
                        order.getOrderId(),
                        ex.getMessage());
            }
        });
    }

    public void sendToRetryTopic(Order order) {
        log.warn("Sending order to retry topic: {}", order.getOrderId());
        kafkaTemplate.send("${app.kafka.topics.orders-retry}",
                order.getOrderId().toString(),
                order);
    }

    public void sendToDLQ(Order order, String reason) {
        log.error("Sending order to DLQ: {} - Reason: {}", order.getOrderId(), reason);
        kafkaTemplate.send("${app.kafka.topics.orders-dlq}",
                order.getOrderId().toString(),
                order);
    }
}