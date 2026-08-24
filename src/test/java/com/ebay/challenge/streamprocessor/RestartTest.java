package com.ebay.challenge.streamprocessor;

import com.ebay.challenge.streamprocessor.core.InMemoryOffsetStore;
import com.ebay.challenge.streamprocessor.core.InMemorySource;
import com.ebay.challenge.streamprocessor.core.SourceRecord;
import com.ebay.challenge.streamprocessor.model.AttributedPageView;
import com.ebay.challenge.streamprocessor.output.InMemorySink;
import com.ebay.challenge.streamprocessor.processing.ProcessorHarness;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.List;
import java.util.Map;

import static com.ebay.challenge.streamprocessor.TestSupport.byId;
import static com.ebay.challenge.streamprocessor.TestSupport.sixUserScenario;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

/**
 * Process half the stream, "crash" (stop without draining), then restart against the SAME
 * durable sink and offset store and process everything. Committed offsets are skipped; the
 * idempotent sink and click-id dedup absorb any reprocessing, so the final output is exactly
 * correct — demonstrating at-least-once delivery with exactly-once output.
 */
class RestartTest {

    private static final int PARTITIONS = 4;

    @Test
    void restartFromCommittedOffsetsProducesCorrectOutput() {
        List<SourceRecord> records = sixUserScenario(PARTITIONS).readAll();

        // Durable across the crash:
        InMemorySink sink = new InMemorySink();
        InMemoryOffsetStore offsets = new InMemoryOffsetStore();

        // Run 1: process the first half, then crash without draining.
        new ProcessorHarness(PARTITIONS, Duration.ofMinutes(2), sink, offsets)
                .runWithoutDraining(records, records.size() / 2);

        // Run 2: fresh workers/state, same durable sink + offsets, full stream + drain.
        new ProcessorHarness(PARTITIONS, Duration.ofMinutes(2), sink, offsets)
                .run(sixUserScenario(PARTITIONS));

        Map<String, AttributedPageView> out = byId(sink);
        assertEquals(6, out.size(), "no lost or duplicated outputs after restart");
        assertEquals("campaign_A", out.get("pv_1").getAttributedCampaignId());
        assertEquals("campaign_B", out.get("pv_2").getAttributedCampaignId());
        assertEquals("campaign_D", out.get("pv_3").getAttributedCampaignId());
        assertNull(out.get("pv_4").getAttributedCampaignId());
        assertEquals("campaign_F", out.get("pv_5").getAttributedCampaignId());
        assertNull(out.get("pv_6").getAttributedCampaignId());
    }
}
