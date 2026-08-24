package com.ebay.challenge.streamprocessor;

import com.ebay.challenge.streamprocessor.core.InMemorySource;
import com.ebay.challenge.streamprocessor.model.AdClickEvent;
import com.ebay.challenge.streamprocessor.model.AttributedPageView;
import com.ebay.challenge.streamprocessor.model.PageViewEvent;
import com.ebay.challenge.streamprocessor.output.InMemorySink;

import java.time.Duration;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.Map;

/** Shared builders for the deterministic tests. */
final class TestSupport {

    static final Instant BASE = Instant.parse("2024-01-01T12:00:00Z");

    private TestSupport() { }

    static Instant at(long minutes) {
        return BASE.plus(Duration.ofMinutes(minutes));
    }

    static PageViewEvent pv(String userId, long minute, String eventId) {
        return PageViewEvent.builder()
                .userId(userId)
                .eventTime(at(minute))
                .url("https://example.com/" + eventId)
                .eventId(eventId)
                .build();
    }

    static AdClickEvent click(String userId, long minute, String campaignId, String clickId) {
        return AdClickEvent.builder()
                .userId(userId)
                .eventTime(at(minute))
                .campaignId(campaignId)
                .clickId(clickId)
                .build();
    }

    /** Deterministic partition assignment by user, matching key-based Kafka partitioning. */
    static int partitionFor(String userId, int partitions) {
        return Math.floorMod(userId.hashCode(), partitions);
    }

    static InMemorySource addClick(InMemorySource src, AdClickEvent c, int partitions) {
        return src.add(InMemorySource.TOPIC_AD_CLICKS, partitionFor(c.getUserId(), partitions), c);
    }

    static InMemorySource addPageView(InMemorySource src, PageViewEvent p, int partitions) {
        return src.add(InMemorySource.TOPIC_PAGE_VIEWS, partitionFor(p.getUserId(), partitions), p);
    }

    /** Index emitted records by page_view_id for easy assertions. */
    static Map<String, AttributedPageView> byId(InMemorySink sink) {
        Map<String, AttributedPageView> map = new LinkedHashMap<>();
        for (AttributedPageView r : sink.records()) {
            map.put(r.getPageViewId(), r);
        }
        return map;
    }

    /** The six canonical generator scenarios, in delivery (processing-time) order. */
    static InMemorySource sixUserScenario(int partitions) {
        InMemorySource src = new InMemorySource();
        addClick(src, click("user_1", 5, "campaign_A", "click_1"), partitions);
        addPageView(src, pv("user_1", 10, "pv_1"), partitions);
        addPageView(src, pv("user_2", 15, "pv_2"), partitions);
        addClick(src, click("user_2", 12, "campaign_B", "click_2"), partitions);
        addClick(src, click("user_3", 20, "campaign_C", "click_3a"), partitions);
        addClick(src, click("user_3", 25, "campaign_D", "click_3b"), partitions);
        addPageView(src, pv("user_3", 30, "pv_3"), partitions);
        addClick(src, click("user_4", 35, "campaign_E", "click_4"), partitions);
        addPageView(src, pv("user_5", 45, "pv_5"), partitions);
        addClick(src, click("user_5", 40, "campaign_F", "click_5"), partitions);
        addPageView(src, pv("user_4", 70, "pv_4"), partitions);
        addPageView(src, pv("user_6", 80, "pv_6"), partitions);
        return src;
    }
}
