package com.ebay.challenge.streamprocessor.core;

/**
 * Tracks committed source offsets per {@code (topic, partition)}.
 *
 * <p>In production the authoritative store is the Kafka broker (committed via
 * {@code Acknowledgment}); this interface is primarily the offset abstraction used by the
 * in-memory test harness to drive and assert restart behaviour without a broker.
 *
 * <p>Semantics: {@code commit} records that every offset up to and including the given one
 * has been fully processed and its output durably written. On restart, consumption resumes
 * from {@code lastCommitted + 1}.
 */
public interface OffsetStore {

    /**
     * Record that {@code offset} (and everything before it) is durably processed for the
     * given partition. Must advance monotonically per partition.
     */
    void commit(String topic, int partition, long offset);

    /**
     * Last committed offset for a partition, or {@code -1} if nothing has been committed
     * (consumption then starts at offset 0).
     */
    long lastCommitted(String topic, int partition);
}
