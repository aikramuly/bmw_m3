package com.ebay.challenge.streamprocessor;

import com.ebay.challenge.streamprocessor.core.InMemoryOffsetStore;
import com.ebay.challenge.streamprocessor.core.InMemorySource;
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
import static org.junit.jupiter.api.Assertions.assertNull;

/**
 * A single user with several page views: each must attribute to the most recent click at its own
 * event time — an earlier page view must not "see" a later click.
 */
class MultiplePageViewsTest {

    @Test
    void eachPageViewAttributesToItsOwnLatestPriorClick() {
        int partitions = 1;
        InMemorySource src = new InMemorySource();
        addClick(src, click("user_1", 5, "campaign_A", "click_a"), partitions);
        addClick(src, click("user_1", 25, "campaign_B", "click_b"), partitions);

        addPageView(src, pv("user_1", 4, "pv_before"), partitions);  // before any click
        addPageView(src, pv("user_1", 10, "pv_a"), partitions);      // only click_a is prior
        addPageView(src, pv("user_1", 30, "pv_b1"), partitions);     // click_b is latest prior
        addPageView(src, pv("user_1", 40, "pv_b2"), partitions);     // still click_b, within 30 min

        InMemorySink sink = new InMemorySink();
        new ProcessorHarness(partitions, Duration.ofMinutes(2), sink, new InMemoryOffsetStore()).run(src);

        Map<String, AttributedPageView> out = byId(sink);
        assertEquals(4, out.size());
        assertNull(out.get("pv_before").getAttributedCampaignId());
        assertEquals("campaign_A", out.get("pv_a").getAttributedCampaignId());
        assertEquals("campaign_B", out.get("pv_b1").getAttributedCampaignId());
        assertEquals("campaign_B", out.get("pv_b2").getAttributedCampaignId());
    }
}
