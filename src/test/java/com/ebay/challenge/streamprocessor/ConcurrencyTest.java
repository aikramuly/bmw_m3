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

/**
 * Many users spread across multiple partitions/shards, processed by concurrent workers. Each
 * user has one in-window click, so every page view must attribute to its own campaign — proving
 * the concurrent shards keep per-user state correct without cross-talk.
 */
class ConcurrencyTest {

    private static final int PARTITIONS = 8;
    private static final int USERS = 500;

    @Test
    void concurrentShardsAttributeEveryUserCorrectly() {
        InMemorySource src = new InMemorySource();

        // Interleave clicks and page views across users so shards run genuinely concurrently.
        for (int i = 0; i < USERS; i++) {
            String user = "user_" + i;
            addClick(src, click(user, 10, "campaign_" + i, "click_" + i), PARTITIONS);
        }
        for (int i = 0; i < USERS; i++) {
            String user = "user_" + i;
            addPageView(src, pv(user, 20, "pv_" + i), PARTITIONS); // 10 min after the click -> in window
        }

        InMemorySink sink = new InMemorySink();
        new ProcessorHarness(PARTITIONS, Duration.ofMinutes(2), sink, new InMemoryOffsetStore()).run(src);

        Map<String, AttributedPageView> out = byId(sink);
        assertEquals(USERS, out.size(), "one output per page view");
        for (int i = 0; i < USERS; i++) {
            assertEquals("campaign_" + i, out.get("pv_" + i).getAttributedCampaignId(),
                    "user_" + i + " must attribute to its own campaign");
        }
    }
}
