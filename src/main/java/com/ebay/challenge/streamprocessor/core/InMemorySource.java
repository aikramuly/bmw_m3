package com.ebay.challenge.streamprocessor.core;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * A bounded, in-memory {@link Source} with a small builder that assigns per-partition offsets
 * automatically in the order events are added (i.e. delivery order). Records may be added in
 * any event-time order to exercise out-of-order handling.
 */
public class InMemorySource implements Source {

    public static final String TOPIC_PAGE_VIEWS = "page_views";
    public static final String TOPIC_AD_CLICKS = "ad_clicks";

    private final List<SourceRecord> records = new ArrayList<>();
    private final Map<String, Long> nextOffset = new HashMap<>();

    /** Append a record for a topic/partition; its offset is the next sequential one there. */
    public InMemorySource add(String topic, int partition, StreamEvent payload) {
        long offset = nextOffset.merge(topic + "-" + partition, 0L, (cur, ignored) -> cur + 1);
        records.add(new SourceRecord(topic, partition, offset, payload));
        return this;
    }

    @Override
    public List<SourceRecord> readAll() {
        return List.copyOf(records);
    }
}
