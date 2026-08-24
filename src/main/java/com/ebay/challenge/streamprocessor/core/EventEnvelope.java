package com.ebay.challenge.streamprocessor.core;

/**
 * A source record flowing from ingestion (Layer 1) to a shard worker (Layer 2).
 *
 * <p>Carries the deserialized event together with its source coordinates
 * {@code (topic, partition, offset)} and the {@link CommitHandle} to fire once the
 * derived output is durably written. The {@code partition} is the shard key: the router
 * dispatches solely on it, so a worker owns all state for that partition.
 *
 * @param topic         source topic (identifies the offset namespace together with partition)
 * @param partition     source partition == shard id
 * @param offset        source offset within the partition
 * @param payload       deserialized event ({@code PageViewEvent} or {@code AdClickEvent})
 * @param commitHandle  fired by the worker after durable write; never null (use {@link CommitHandle#NOOP})
 */
public record EventEnvelope(
        String topic,
        int partition,
        long offset,
        StreamEvent payload,
        CommitHandle commitHandle
) {
    public EventEnvelope {
        if (payload == null) {
            throw new IllegalArgumentException("payload must not be null");
        }
        if (commitHandle == null) {
            commitHandle = CommitHandle.NOOP;
        }
    }
}
