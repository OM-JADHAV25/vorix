package com.vorix.contextservice.ingestion.idempotency;

import org.springframework.stereotype.Component;

import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Supplier;

/**
 * Per-partition-key head-of-line serialization guard (CB01 Q-E2) using 256 fair lock stripes
 * so concurrent consumer threads never process events for the same repositoryId/projectId out of order.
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
