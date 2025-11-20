package com.assignment.kafka.service;

import com.assignment.kafka.model.Order;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;

@Slf4j
@Service
public class RetryHandler {

    private final Map<String, AtomicInteger> retryCountMap = new ConcurrentHashMap<>();
    private static final int MAX_RETRY_ATTEMPTS = 3;

    public boolean shouldRetry(String orderId) {
        AtomicInteger retryCount = retryCountMap.computeIfAbsent(
                orderId,
                k -> new AtomicInteger(0)
        );

        int currentRetries = retryCount.incrementAndGet();
        log.info("Retry attempt {} for order {}", currentRetries, orderId);

        return currentRetries < MAX_RETRY_ATTEMPTS;
    }

    public int getRetryCount(String orderId) {
        AtomicInteger count = retryCountMap.get(orderId);
        return count != null ? count.get() : 0;
    }

    public void clearRetryCount(String orderId) {
        retryCountMap.remove(orderId);
        log.debug("Cleared retry count for order {}", orderId);
    }

    public boolean hasExceededMaxRetries(String orderId) {
        return getRetryCount(orderId) >= MAX_RETRY_ATTEMPTS;
    }
}