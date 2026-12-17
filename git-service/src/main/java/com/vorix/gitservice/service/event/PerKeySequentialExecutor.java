package com.vorix.gitservice.service.event;

import org.springframework.stereotype.Component;

import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Supplier;

/**
 * Per-partition-key head-of-line serialization guard (Q-E2 / Section 9.2).
 * Ensures concurrent worker threads never execute two events for the same repositoryId/projectId out of order.
 */
@Component
public class PerKeySequentialExecutor {

    private static final int STRIPES = 256;
    private final ConcurrentHashMap<Integer, ReentrantLock> stripeLocks = new ConcurrentHashMap<>();

    public <T> T executeSerialized(String partitionKey, Supplier<T> action) {
        int stripe = Math.floorMod(partitionKey != null ? partitionKey.hashCode() : 0, STRIPES);
        ReentrantLock lock = stripeLocks.computeIfAbsent(stripe, k -> new ReentrantLock(true));
        lock.lock();
        try {
            return action.get();
        } finally {
            lock.unlock();
        }
    }
}
