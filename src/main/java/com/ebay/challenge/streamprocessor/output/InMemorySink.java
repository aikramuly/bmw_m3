package com.ebay.challenge.streamprocessor.output;

import com.ebay.challenge.streamprocessor.core.Sink;
import com.ebay.challenge.streamprocessor.model.AttributedPageView;

import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;

/**
 * In-memory, idempotent sink for the deterministic test harness and the dashboard.
 *
 * <p>Idempotent on {@code page_view_id} (same contract as {@link SqliteSink}): a repeated
 * write for an id already present is ignored, so restart/redelivery does not duplicate.
 * Thread-safe because, unlike per-shard state, the sink is shared across workers.
 */
public class InMemorySink implements Sink {

    private final Map<String, AttributedPageView> byId = new ConcurrentHashMap<>();
    private final List<AttributedPageView> writeOrder = new CopyOnWriteArrayList<>();

    @Override
    public void write(AttributedPageView record) {
        AttributedPageView previous = byId.putIfAbsent(record.getPageViewId(), record);
        if (previous == null) {
            writeOrder.add(record);
        }
    }

    /** Deduplicated records in first-write order. */
    public List<AttributedPageView> records() {
        return List.copyOf(writeOrder);
    }

    public AttributedPageView get(String pageViewId) {
        return byId.get(pageViewId);
    }

    public int size() {
        return byId.size();
    }
}
