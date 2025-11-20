package com.assignment.kafka.dto;

import lombok.Data;

import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

@Data
public class PriceAggregation {
    private final String product;
    private final AtomicInteger count = new AtomicInteger(0);
    private final AtomicReference<Double> totalPrice = new AtomicReference<>(0.0);

    public PriceAggregation(String product) {
        this.product = product;
    }

    public void addPrice(float price) {
        count.incrementAndGet();
        totalPrice.updateAndGet(current -> current + price);
    }

    public double getAveragePrice() {
        int orderCount = count.get();
        return orderCount > 0 ? totalPrice.get() / orderCount : 0.0;
    }

    public int getCount() {
        return count.get();
    }
}