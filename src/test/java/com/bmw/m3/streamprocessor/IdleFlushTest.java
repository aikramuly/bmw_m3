package com.bmw.m3.streamprocessor;

import com.bmw.m3.streamprocessor.core.CommitHandle;
import com.bmw.m3.streamprocessor.core.EventEnvelope;
import com.bmw.m3.streamprocessor.core.InMemorySource;
import com.bmw.m3.streamprocessor.core.StreamEvent;
import com.bmw.m3.streamprocessor.model.AttributedPageView;
import com.bmw.m3.streamprocessor.output.InMemorySink;
import com.bmw.m3.streamprocessor.worker.ShardRouter;
import org.junit.jupiter.api.Test;

import java.time.Duration;

import static com.bmw.m3.streamprocessor.TestSupport.click;
import static com.bmw.m3.streamprocessor.TestSupport.pv;
import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * Idle-partition flush: when a shard stops receiving events, buffered page views must be
 * released even though no end-of-stream drain is called and the click watermark never advances
 * past them. This is the live-stream tail behaviour the Kafka path relies on.
 *
 * <p>Setup is chosen so the watermark path CANNOT emit on its own: the only click is at 12:05,
 * so the click watermark tops out at 12:03 — below the page view's 12:10 event time. Without a
 * drain, only the idle flush can produce output.
 */
class IdleFlushTest {

    private static EventEnvelope env(String topic, long offset, StreamEvent payload) {
        return new EventEnvelope(topic, 0, offset, payload, CommitHandle.NOOP);
    }

    @Test
    void idleFlushEmitsBufferedPageViewWithoutDrain() {
        InMemorySink sink = new InMemorySink();
        ShardRouter router = new ShardRouter(1, Duration.ofMinutes(2), sink, 300); // 300ms idle window
        router.start();
        try {
            router.route(env(InMemorySource.TOPIC_AD_CLICKS, 0, click("user_1", 5, "campaign_A", "click_1")));
            router.route(env(InMemorySource.TOPIC_PAGE_VIEWS, 0, pv("user_1", 10, "pv_1")));
            router.awaitIdle(Duration.ofSeconds(2)); // both processed; pv_1 now buffered

            // Never drained: the idle flush (after ~300ms of no events) is what releases pv_1.
            await().atMost(Duration.ofSeconds(3)).until(() -> sink.size() == 1);
            AttributedPageView out = sink.get("pv_1");
            assertEquals("campaign_A", out.getAttributedCampaignId());
            assertEquals("click_1", out.getAttributedClickId());
        } finally {
            router.stop();
        }
    }

    @Test
    void withoutIdleFlushPageViewStaysBuffered() throws InterruptedException {
        InMemorySink sink = new InMemorySink();
        ShardRouter router = new ShardRouter(1, Duration.ofMinutes(2), sink, 0); // idle-flush disabled
        router.start();
        try {
            router.route(env(InMemorySource.TOPIC_AD_CLICKS, 0, click("user_1", 5, "campaign_A", "click_1")));
            router.route(env(InMemorySource.TOPIC_PAGE_VIEWS, 0, pv("user_1", 10, "pv_1")));
            router.awaitIdle(Duration.ofSeconds(2));

            Thread.sleep(500); // give an idle flush time to fire if it (wrongly) would
            assertEquals(0, sink.size(), "no drain + no idle-flush => page view must stay buffered");
        } finally {
            router.stop();
        }
    }
}
