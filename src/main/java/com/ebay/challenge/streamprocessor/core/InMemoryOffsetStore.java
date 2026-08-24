package com.ebay.challenge.streamprocessor.core;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * In-memory {@link OffsetStore} for the deterministic test harness. Also usable as an
 * {@link OffsetManager.Committer} via {@code offsetStore::commit}.
 *
 * <p>A test simulates a crash by discarding everything <i>except</i> this store, then rebuilds
 * the processor and resumes each partition from {@link #lastCommitted} + 1.
 */
public class InMemoryOffsetStore implements OffsetStore {

    private record PartitionKey(String topic, int partition) { }

    private final Map<PartitionKey, Long> committed = new ConcurrentHashMap<>();

    @Override
    public void commit(String topic, int partition, long offset) {
        committed.merge(new PartitionKey(topic, partition), offset, Math::max);
    }

    @Override
    public long lastCommitted(String topic, int partition) {
        return committed.getOrDefault(new PartitionKey(topic, partition), -1L);
    }
}
