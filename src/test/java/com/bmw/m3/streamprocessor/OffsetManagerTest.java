package com.bmw.m3.streamprocessor;

import com.bmw.m3.streamprocessor.core.OffsetManager;
import org.junit.jupiter.api.Test;

import java.util.HashMap;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * Unit tests for contiguous-prefix offset commits. Offsets are finalized out of order (page
 * views by watermark, clicks by eviction), so only the highest gap-free prefix may be committed.
 */
class OffsetManagerTest {

    @Test
    void commitsOnlyTheContiguousPrefix() {
        Map<String, Long> committed = new HashMap<>();
        OffsetManager om = new OffsetManager((t, p, o) -> committed.put(t + "-" + p, o));

        om.finalizeOffset("t", 0, 2);                 // gap at 0,1 -> nothing committed
        assertEquals(null, committed.get("t-0"));

        om.finalizeOffset("t", 0, 0);                 // 0 contiguous -> commit 0
        assertEquals(0L, committed.get("t-0"));

        om.finalizeOffset("t", 0, 1);                 // fills the gap -> jump to 2 -> commit 2
        assertEquals(2L, committed.get("t-0"));
        assertEquals(2L, om.committedOffset("t", 0));
    }

    @Test
    void ignoresAlreadyCommittedOffsets() {
        Map<String, Long> committed = new HashMap<>();
        OffsetManager om = new OffsetManager((t, p, o) -> committed.put(t + "-" + p, o));

        om.finalizeOffset("t", 0, 0);
        om.finalizeOffset("t", 0, 1);                 // committed through 1
        om.finalizeOffset("t", 0, 0);                 // replayed finalize -> ignored
        assertEquals(1L, om.committedOffset("t", 0));
    }

    @Test
    void tracksPartitionsIndependently() {
        Map<String, Long> committed = new HashMap<>();
        OffsetManager om = new OffsetManager((t, p, o) -> committed.put(t + "-" + p, o));

        om.finalizeOffset("t", 0, 0);
        om.finalizeOffset("t", 1, 0);
        assertEquals(0L, committed.get("t-0"));
        assertEquals(0L, committed.get("t-1"));
    }

    @Test
    void resumesFromSeekOffset() {
        Map<String, Long> committed = new HashMap<>();
        OffsetManager om = new OffsetManager((t, p, o) -> committed.put(t + "-" + p, o));

        om.seek("t", 0, 5);                            // offsets < 5 already committed before restart
        om.finalizeOffset("t", 0, 4);                  // below start -> ignored
        assertEquals(null, committed.get("t-0"));

        om.finalizeOffset("t", 0, 5);                  // first expected -> commit 5
        assertEquals(5L, committed.get("t-0"));
    }

    @Test
    void commitHandleFinalizesOffset() {
        Map<String, Long> committed = new HashMap<>();
        OffsetManager om = new OffsetManager((t, p, o) -> committed.put(t + "-" + p, o));

        // Drive via the CommitHandle (what the engine actually fires), not finalizeOffset directly.
        om.handleFor("t", 0, 0).commit();
        om.handleFor("t", 0, 1).commit();

        assertEquals(1L, committed.get("t-0"));
        assertEquals(1L, om.committedOffset("t", 0));
    }

    @Test
    void committedOffsetDefaultsToMinusOne() {
        OffsetManager om = new OffsetManager((t, p, o) -> { });
        assertEquals(-1L, om.committedOffset("unknown", 0));
    }
}
