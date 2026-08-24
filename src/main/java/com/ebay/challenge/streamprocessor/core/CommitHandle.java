package com.ebay.challenge.streamprocessor.core;

/**
 * Callback fired by a shard worker once the output derived from an event has been
 * durably written to the sink. Committing the source offset only through this handle
 * guarantees offsets are never committed before output durability.
 *
 * <p>Production binds this to a Kafka {@code Acknowledgment}; tests bind it to an
 * in-memory {@link OffsetStore}. Implementations must be safe to call once per event.
 */
@FunctionalInterface
public interface CommitHandle {

    /**
     * Commit the source offset for the event this handle was created for.
     * Must be idempotent: calling more than once has no additional effect.
     */
    void commit();

    /** A no-op handle, useful when an event carries no committable offset (e.g. tests). */
    CommitHandle NOOP = () -> { };
}
