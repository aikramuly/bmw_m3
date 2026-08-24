package com.bmw.m3.streamprocessor;

import com.bmw.m3.streamprocessor.core.InMemoryOffsetStore;
import com.bmw.m3.streamprocessor.core.InMemorySource;
import com.bmw.m3.streamprocessor.model.AttributedPageView;
import com.bmw.m3.streamprocessor.output.InMemorySink;
import com.bmw.m3.streamprocessor.processing.ProcessorHarness;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.Map;

import static com.bmw.m3.streamprocessor.TestSupport.addClick;
import static com.bmw.m3.streamprocessor.TestSupport.addPageView;
import static com.bmw.m3.streamprocessor.TestSupport.byId;
import static com.bmw.m3.streamprocessor.TestSupport.click;
import static com.bmw.m3.streamprocessor.TestSupport.pv;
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

    @Test
    void duplicateClickIdKeepsFirstEvenIfPayloadDiffers() {
        int partitions = 1;
        InMemorySource src = new InMemorySource();
        addClick(src, click("user_1", 5, "campaign_A", "click_1"), partitions);
        addClick(src, click("user_1", 5, "campaign_Z", "click_1"), partitions); // same click_id, different campaign -> ignored
        addPageView(src, pv("user_1", 10, "pv_1"), partitions);

        InMemorySink sink = new InMemorySink();
        new ProcessorHarness(partitions, Duration.ofMinutes(2), sink, new InMemoryOffsetStore()).run(src);

        assertEquals("campaign_A", byId(sink).get("pv_1").getAttributedCampaignId(),
                "dedup by click_id keeps the first click seen");
    }
}
