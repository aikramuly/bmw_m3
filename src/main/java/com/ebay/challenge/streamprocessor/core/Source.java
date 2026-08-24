package com.ebay.challenge.streamprocessor.core;

import java.util.List;

/**
 * A bounded input stream for the deterministic harness. Returns records in delivery
 * (processing-time) order — deliberately NOT sorted by event time, so out-of-order handling
 * is exercised. The Kafka listeners are the production counterpart of this abstraction.
 */
public interface Source {

    /** All records this source will ever yield, in delivery order. */
    List<SourceRecord> readAll();
}
