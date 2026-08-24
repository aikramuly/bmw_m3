package com.ebay.challenge.streamprocessor;

import com.ebay.challenge.streamprocessor.core.InMemoryOffsetStore;
import com.ebay.challenge.streamprocessor.core.InMemorySource;
import com.ebay.challenge.streamprocessor.engine.JoinEngine;
import com.ebay.challenge.streamprocessor.model.AttributedPageView;
import com.ebay.challenge.streamprocessor.output.InMemorySink;
import com.ebay.challenge.streamprocessor.processing.ProcessorHarness;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.Map;

import static com.ebay.challenge.streamprocessor.TestSupport.addClick;
import static com.ebay.challenge.streamprocessor.TestSupport.addPageView;
import static com.ebay.challenge.streamprocessor.TestSupport.byId;
import static com.ebay.challenge.streamprocessor.TestSupport.click;
import static com.ebay.challenge.streamprocessor.TestSupport.pv;
import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * A click whose event time is genuinely behind the watermark (later clicks already advanced it)
 * is dropped and cannot supersede attribution.
 */
class LateDataTest {

    @Test
    void dropsClickBehindTheWatermark() {
        int partitions = 1;
        InMemorySource src = new InMemorySource();
        // Clicks advance the watermark to 12:20 - 2min = 12:18 ...
        addClick(src, click("user_1", 0, "campaign_A", "click_a"), partitions);   // et 12:00
        addClick(src, click("user_1", 20, "campaign_B", "click_b"), partitions);  // et 12:20
        // ... so this click at 12:00 is now beyond allowed lateness -> dropped.
        addClick(src, click("user_1", 0, "campaign_C", "click_c"), partitions);   // et 12:00 (late)
        // Page view at 12:25: newest in-window stored click is click_b (12:20).
        addPageView(src, pv("user_1", 25, "pv_1"), partitions);

        InMemorySink sink = new InMemorySink();
        ProcessorHarness harness =
                new ProcessorHarness(partitions, Duration.ofMinutes(2), sink, new InMemoryOffsetStore());
        harness.run(src);

        Map<String, AttributedPageView> out = byId(sink);
        assertEquals(1, out.size());
        assertEquals("campaign_B", out.get("pv_1").getAttributedCampaignId());

        long dropped = harness.engines().stream().mapToLong(JoinEngine::getDroppedCount).sum();
        assertEquals(1, dropped, "the late click must be dropped");
    }
}
