package com.ebay.challenge.streamprocessor.core;

/**
 * A raw record as delivered by a source stream: the offset coordinates plus the (already
 * deserialized) event. Mirrors the challenge's {@code (topic, partition, offset, payload)}
 * contract; the harness deserializes up front for determinism, the Kafka path deserializes
 * in the listener.
 */
public record SourceRecord(String topic, int partition, long offset, StreamEvent payload) { }
