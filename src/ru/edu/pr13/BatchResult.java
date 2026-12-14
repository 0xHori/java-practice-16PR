package ru.edu.pr13;

import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.atomic.AtomicInteger;

public class BatchResult {
    private final AtomicInteger success = new AtomicInteger();
    private final ConcurrentMap<String, String> errors = new ConcurrentHashMap<>();

    public void registerSuccess() {
        success.incrementAndGet();
    }

    public void registerError(String id, String message) {
        errors.put(id, message);
    }

    public int successCount() {
        return success.get();
    }

    public ConcurrentMap<String, String> errors() {
        return new ConcurrentHashMap<>(errors);
    }
}
