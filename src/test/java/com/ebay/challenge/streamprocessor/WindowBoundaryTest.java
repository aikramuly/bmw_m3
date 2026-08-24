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

/** The 30-minute attribution window is inclusive at exactly 30 min and excludes 31 min. */
class WindowBoundaryTest {

    @Test
    void exactlyThirtyMinutesIsAttributedButThirtyOneIsNot() {
        int partitions = 2;
        InMemorySource src = new InMemorySource();
        addClick(src, click("user_in", 0, "campaign_IN", "click_in"), partitions);
        addPageView(src, pv("user_in", 30, "pv_in"), partitions);   // exactly 30 min later
        addClick(src, click("user_out", 0, "campaign_OUT", "click_out"), partitions);
        addPageView(src, pv("user_out", 31, "pv_out"), partitions); // 31 min later

        InMemorySink sink = new InMemorySink();
        new ProcessorHarness(partitions, Duration.ofMinutes(2), sink, new InMemoryOffsetStore()).run(src);

        Map<String, AttributedPageView> out = byId(sink);
        assertEquals("campaign_IN", out.get("pv_in").getAttributedCampaignId());
        assertNull(out.get("pv_out").getAttributedCampaignId());
    }
}
