package com.ebay.challenge.streamprocessor.consumer;

import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;

import java.util.Map;
import java.util.NavigableMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentSkipListMap;

/**
 * Holds the Spring Kafka {@link Acknowledgment} for each in-flight record so offsets can be
 * committed in contiguous order, decided by the {@link com.ebay.challenge.streamprocessor.core.OffsetManager}.
 *
 * <p>Spring Kafka's {@code acknowledge()} commits that record's offset. Committing out of order
 * would skip earlier, still-outstanding offsets on restart — so we only ack a record once the
 * OffsetManager reports the contiguous prefix has reached it via {@link #commitThrough}.
 */
@Slf4j
@Component
public class KafkaAckRegistry {

    private record PartitionKey(String topic, int partition) { }

    private final Map<PartitionKey, NavigableMap<Long, Acknowledgment>> acks = new ConcurrentHashMap<>();

    /** Remember the acknowledgment for a delivered record. */
    public void register(String topic, int partition, long offset, Acknowledgment ack) {
        acks.computeIfAbsent(new PartitionKey(topic, partition), k -> new ConcurrentSkipListMap<>())
                .put(offset, ack);
    }

    /**
     * Commit everything through {@code offset}: acknowledge the record at {@code offset} (which
     * commits that offset in Kafka) and drop all remembered acks at or below it. Called by the
     * OffsetManager committer once the contiguous prefix reaches {@code offset}.
     */
    public void commitThrough(String topic, int partition, long offset) {
        NavigableMap<Long, Acknowledgment> partitionAcks = acks.get(new PartitionKey(topic, partition));
        if (partitionAcks == null) {
            return;
        }
        Acknowledgment ack = partitionAcks.get(offset);
        if (ack != null) {
            ack.acknowledge();
        }
        partitionAcks.headMap(offset, true).clear();
    }
}
