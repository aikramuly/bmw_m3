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
 * The six canonical scenarios from {@code data_generator.py}, fed in delivery (processing-time)
 * order — deliberately out of event-time order — and asserted exactly on final output.
 */
class AttributionScenarioTest {

    private static final int PARTITIONS = 4;

    @Test
    void attributesAllScenariosCorrectly() {
        InMemorySource src = new InMemorySource();
        // Delivery order == processing-time order from the generator.
        addClick(src, click("user_1", 5, "campaign_A", "click_1"), PARTITIONS);       // normal
        addPageView(src, pv("user_1", 10, "pv_1"), PARTITIONS);
        addPageView(src, pv("user_2", 15, "pv_2"), PARTITIONS);                        // pv before its click
        addClick(src, click("user_2", 12, "campaign_B", "click_2"), PARTITIONS);
        addClick(src, click("user_3", 20, "campaign_C", "click_3a"), PARTITIONS);      // two clicks in window
        addClick(src, click("user_3", 25, "campaign_D", "click_3b"), PARTITIONS);
        addPageView(src, pv("user_3", 30, "pv_3"), PARTITIONS);
        addClick(src, click("user_4", 35, "campaign_E", "click_4"), PARTITIONS);       // click >30min before pv
        addPageView(src, pv("user_5", 45, "pv_5"), PARTITIONS);                        // click delivered after pv
        addClick(src, click("user_5", 40, "campaign_F", "click_5"), PARTITIONS);
        addPageView(src, pv("user_4", 70, "pv_4"), PARTITIONS);                        // 35min after its click
        addPageView(src, pv("user_6", 80, "pv_6"), PARTITIONS);                        // no click

        InMemorySink sink = new InMemorySink();
        new ProcessorHarness(PARTITIONS, Duration.ofMinutes(2), sink, new InMemoryOffsetStore())
                .run(src);

        Map<String, AttributedPageView> out = byId(sink);
        assertEquals(6, out.size(), "one attributed_page_view per page_view");

        assertEquals("campaign_A", out.get("pv_1").getAttributedCampaignId());
        assertEquals("click_1", out.get("pv_1").getAttributedClickId());

        assertEquals("campaign_B", out.get("pv_2").getAttributedCampaignId()); // out-of-order click still joins

        assertEquals("campaign_D", out.get("pv_3").getAttributedCampaignId()); // latest of two clicks
        assertEquals("click_3b", out.get("pv_3").getAttributedClickId());

        assertNull(out.get("pv_4").getAttributedCampaignId());                 // click older than 30 min
        assertNull(out.get("pv_6").getAttributedCampaignId());                 // no click at all

        // pv_5: click_5 (event_time 12:40) is the newest click seen, so by EVENT-TIME watermark
        // it is on time, not late, and falls in the 30-min window -> campaign_F.
        assertEquals("campaign_F", out.get("pv_5").getAttributedCampaignId());
    }
}
