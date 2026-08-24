package com.ebay.challenge.streamprocessor;

import com.ebay.challenge.streamprocessor.core.InMemoryOffsetStore;
import com.ebay.challenge.streamprocessor.core.InMemorySource;
import com.ebay.challenge.streamprocessor.engine.JoinEngine;
import com.ebay.challenge.streamprocessor.output.InMemorySink;
import com.ebay.challenge.streamprocessor.processing.ProcessorHarness;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.List;

import static com.ebay.challenge.streamprocessor.TestSupport.addClick;
import static com.ebay.challenge.streamprocessor.TestSupport.addPageView;
import static com.ebay.challenge.streamprocessor.TestSupport.click;
import static com.ebay.challenge.streamprocessor.TestSupport.pv;
import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * Memory is bounded: as the watermark advances past clicks' windows they are evicted, and after
 * end-of-stream drain no click state or buffered page views remain.
 */
class StateEvictionTest {

    @Test
    void stateIsFullyEvictedAfterProcessing() {
        int partitions = 1;
        InMemorySource src = new InMemorySource();
        // A long-running single-user stream; later clicks push the watermark past earlier windows.
        for (int minute = 0; minute <= 200; minute += 10) {
            addClick(src, click("user_1", minute, "campaign_" + minute, "click_" + minute), partitions);
            addPageView(src, pv("user_1", minute + 1, "pv_" + minute), partitions);
        }

        InMemorySink sink = new InMemorySink();
        ProcessorHarness harness =
                new ProcessorHarness(partitions, Duration.ofMinutes(2), sink, new InMemoryOffsetStore());
        harness.run(src);

        List<JoinEngine> engines = harness.engines();
        long remainingClicks = engines.stream().mapToLong(JoinEngine::getStateClickCount).sum();
        long bufferedPageViews = engines.stream().mapToLong(JoinEngine::getBufferedPageViewCount).sum();

        assertEquals(0, remainingClicks, "all clicks evicted after drain");
        assertEquals(0, bufferedPageViews, "all page views emitted after drain");
        assertEquals(21, sink.size(), "one output per page view");
    }
}
