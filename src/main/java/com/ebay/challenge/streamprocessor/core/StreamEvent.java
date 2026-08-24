package com.ebay.challenge.streamprocessor.core;

import java.time.Instant;

/**
 * Common view over the two input event types so watermark tracking, routing and
 * eviction can operate uniformly. Implemented by the concrete model classes.
 */
public interface StreamEvent {

    /** Partition key of the join — a user's clicks and page views share a shard. */
    String getUserId();

    /** Event-time timestamp used for watermarks and the 30-minute attribution window. */
    Instant getEventTime();
}
