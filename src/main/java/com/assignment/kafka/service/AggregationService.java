package com.assignment.kafka.service;

import com.assignment.kafka.dto.PriceAggregation;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;

import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

@Slf4j
@Service
public class AggregationService {

    private final AtomicInteger totalOrders = new AtomicInteger(0);
    private final AtomicReference<Double> totalPrice = new AtomicReference<>(0.0);
    private final ConcurrentHashMap<String, PriceAggregation> productAggregations =
            new ConcurrentHashMap<>();

    public void addOrder(String product, float price) {
        // Update overall aggregation
        int count = totalOrders.incrementAndGet();
        totalPrice.updateAndGet(current -> current + price);
        double runningAverage = totalPrice.get() / count;

        log.info("Overall Running Average: ${} (Total Orders: {})",
                String.format("%.2f", runningAverage), count);

        // Update product-specific aggregation
        productAggregations.compute(product, (key, agg) -> {
            if (agg == null) {
                agg = new PriceAggregation(product);
            }
            agg.addPrice(price);
            log.info("Product [{}] Running Average: ${} (Orders: {})",
                    product,
                    String.format("%.2f", agg.getAveragePrice()),
                    agg.getCount());
            return agg;
        });
    }

    public double getOverallAveragePrice() {
        int count = totalOrders.get();
        return count > 0 ? totalPrice.get() / count : 0.0;
    }

    public PriceAggregation getProductAggregation(String product) {
        return productAggregations.get(product);
    }

    public void printStatistics() {
        log.info("=== AGGREGATION STATISTICS ===");
        log.info("Total Orders Processed: {}", totalOrders.get());
        log.info("Overall Average Price: ${}",
                String.format("%.2f", getOverallAveragePrice()));
        log.info("Products Tracked: {}", productAggregations.size());

        productAggregations.forEach((product, agg) ->
                log.info("  {} - Avg: ${}, Count: {}",
                        product,
                        String.format("%.2f", agg.getAveragePrice()),
                        agg.getCount())
        );
        log.info("==============================");
    }
}