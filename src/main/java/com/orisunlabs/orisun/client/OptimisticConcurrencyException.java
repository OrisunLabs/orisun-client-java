package com.orisunlabs.orisun.client;

public class OptimisticConcurrencyException extends RuntimeException {
    private final long expectedVersion;
    private final long actualVersion;

    public OptimisticConcurrencyException(String message, long expectedVersion, long actualVersion) {
        super(message);
        this.expectedVersion = expectedVersion;
        this.actualVersion = actualVersion;
    }

    /** The expected commit position, or -1 if it is unknown. */
    public long getExpectedVersion() {
        return expectedVersion;
    }

    /** The actual commit position, or -1 if it is unknown. */
    public long getActualVersion() {
        return actualVersion;
    }
}
