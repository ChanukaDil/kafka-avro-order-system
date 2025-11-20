package com.assignment.kafka.consumer;

import com.assignment.kafka.model.Order;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Service;

import java.io.FileWriter;
import java.io.IOException;
import java.io.PrintWriter;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;

@Slf4j
@Service
public class DeadLetterQueueConsumer {

    private static final String DLQ_LOG_FILE = "dlq-orders.log";
    private static final DateTimeFormatter formatter =
            DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss");

    @KafkaListener(
            topics = "${app.kafka.topics.orders-dlq}",
            groupId = "dlq-consumer-group",
            containerFactory = "dlqKafkaListenerContainerFactory"
    )
    public void consumeDLQOrder(ConsumerRecord<String, Order> record,
                                Acknowledgment acknowledgment) {
        Order order = record.value();

        log.error("=== DEAD LETTER QUEUE ===");
        log.error("Failed Order ID: {}", order.getOrderId());
        log.error("Product: {}", order.getProduct());
        log.error("Price: ${}", order.getPrice());
        log.error("Original Timestamp: {}", order.getTimestamp());
        log.error("========================");

        // Log to file for permanent record
        logToFile(order);

        // In production, you might:
        // 1. Store in database for manual review
        // 2. Send alert/notification
        // 3. Trigger manual intervention workflow

        acknowledgment.acknowledge();
    }

    private void logToFile(Order order) {
        try (FileWriter fw = new FileWriter(DLQ_LOG_FILE, true);
             PrintWriter pw = new PrintWriter(fw)) {

            pw.println(String.format("[%s] DLQ Order - ID: %s, Product: %s, Price: $%.2f",
                    LocalDateTime.now().format(formatter),
                    order.getOrderId(),
                    order.getProduct(),
                    order.getPrice()));

        } catch (IOException e) {
            log.error("Failed to write DLQ order to file: {}", e.getMessage());
        }
    }
}