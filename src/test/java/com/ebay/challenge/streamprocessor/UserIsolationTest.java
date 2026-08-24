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
 * Attribution is keyed by user. Two users sharing the SAME shard must not cross-attribute: one
 * user's click must never be attached to another user's page view.
 */
class UserIsolationTest {

    @Test
    void oneUsersClickDoesNotAttributeAnothersPageView() {
        int partitions = 1; // force both users onto the same worker/state store
        InMemorySource src = new InMemorySource();
        addClick(src, click("user_A", 5, "campaign_A", "click_a"), partitions);
        addPageView(src, pv("user_A", 10, "pv_A"), partitions);   // has its own click
        addPageView(src, pv("user_B", 10, "pv_B"), partitions);   // no click for user_B

        InMemorySink sink = new InMemorySink();
        new ProcessorHarness(partitions, Duration.ofMinutes(2), sink, new InMemoryOffsetStore()).run(src);

        Map<String, AttributedPageView> out = byId(sink);
        assertEquals("campaign_A", out.get("pv_A").getAttributedCampaignId());
        assertNull(out.get("pv_B").getAttributedCampaignId(), "user_B must not borrow user_A's click");
    }
}
