package com.ebay.challenge.streamprocessor;

import com.ebay.challenge.streamprocessor.state.WatermarkTracker;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.time.Instant;

import static com.ebay.challenge.streamprocessor.TestSupport.at;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Unit tests for the concrete watermark rule: max event time minus allowed lateness. */
class WatermarkTrackerTest {

    @Test
    void startsAtMinUntilFirstObservation() {
        WatermarkTracker wm = new WatermarkTracker(Duration.ofMinutes(2));
        assertEquals(Instant.MIN, wm.watermark());
    }

    @Test
    void advancesMonotonicallyAndSubtractsLateness() {
        WatermarkTracker wm = new WatermarkTracker(Duration.ofMinutes(2));
        wm.observe(at(10));
        assertEquals(at(8), wm.watermark());   // 12:10 - 2min

        wm.observe(at(5));                       // older event does not move it back
        assertEquals(at(8), wm.watermark());

        wm.observe(at(30));
        assertEquals(at(28), wm.watermark());
    }

    @Test
    void tooLateIsStrictlyBeforeWatermark() {
        WatermarkTracker wm = new WatermarkTracker(Duration.ofMinutes(2));
        wm.observe(at(10));                       // watermark = 12:08
        assertTrue(wm.isTooLate(at(7)));         // before watermark -> late
        assertFalse(wm.isTooLate(at(8)));        // exactly at watermark -> on time
        assertFalse(wm.isTooLate(at(20)));       // ahead of watermark -> on time
    }

    @Test
    void finishJumpsWatermarkToMax() {
        WatermarkTracker wm = new WatermarkTracker(Duration.ofMinutes(2));
        wm.observe(at(10));
        wm.finish();
        assertEquals(Instant.MAX, wm.watermark());
    }
}
