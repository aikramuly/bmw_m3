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

/** Duplicate clicks collapse to one attribution; duplicate page views collapse to one output. */
class DuplicateAndIdempotencyTest {

    @Test
    void duplicateClicksAndPageViewsProduceOneOutput() {
        int partitions = 1;
        InMemorySource src = new InMemorySource();
        addClick(src, click("user_1", 5, "campaign_A", "click_1"), partitions);
        addClick(src, click("user_1", 5, "campaign_A", "click_1"), partitions);  // duplicate click id
        addPageView(src, pv("user_1", 10, "pv_1"), partitions);
        addPageView(src, pv("user_1", 10, "pv_1"), partitions);                  // duplicate page view id

        InMemorySink sink = new InMemorySink();
        new ProcessorHarness(partitions, Duration.ofMinutes(2), sink, new InMemoryOffsetStore()).run(src);

        Map<String, AttributedPageView> out = byId(sink);
        assertEquals(1, out.size(), "idempotent on page_view_id");
        assertEquals("campaign_A", out.get("pv_1").getAttributedCampaignId());
    }
}
