package com.bmw.m3.streamprocessor;

import com.bmw.m3.streamprocessor.state.ClickStateStore;
import org.junit.jupiter.api.Test;

import static com.bmw.m3.streamprocessor.TestSupport.at;
import static com.bmw.m3.streamprocessor.TestSupport.click;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Unit tests for storage, floor/window queries, dedup, and eviction. */
class ClickStateStoreTest {

    @Test
    void dedupsByClickId() {
        ClickStateStore store = new ClickStateStore();
        assertTrue(store.addClick(click("u", 5, "A", "c1")));
        assertFalse(store.addClick(click("u", 5, "A", "c1")), "same click_id is a duplicate");
        assertEquals(1, store.getTotalClickCount());
        assertEquals(1, store.getTrackedUserCount());
    }

    @Test
    void findsLatestPriorClickWithinWindow() {
        ClickStateStore store = new ClickStateStore();
        store.addClick(click("u", 5, "A", "c1"));
        store.addClick(click("u", 8, "B", "c2"));

        assertEquals("c2", store.findAttributableClick("u", at(10)).getClickId(), "latest prior wins");
        assertNull(store.findAttributableClick("u", at(4)), "no click before 12:04");
        assertNull(store.findAttributableClick("other", at(10)), "different user has no clicks");
    }

    @Test
    void respectsThirtyMinuteWindowBoundary() {
        ClickStateStore store = new ClickStateStore();
        store.addClick(click("u", 0, "A", "c1")); // 12:00

        assertEquals("c1", store.findAttributableClick("u", at(30)).getClickId(), "exactly 30 min is in window");
        assertNull(store.findAttributableClick("u", at(31)), "31 min before is out of window");
    }

    @Test
    void evictsOldClicksAndCleansEmptyUsers() {
        ClickStateStore store = new ClickStateStore();
        store.addClick(click("u", 5, "A", "c1"));
        store.addClick(click("u", 8, "B", "c2"));

        assertEquals(1, store.evictOldClicks(at(8)), "c1 (12:05) is strictly before 12:08");
        assertEquals(1, store.getTotalClickCount());

        assertEquals(1, store.evictOldClicks(at(9)), "c2 (12:08) now evicted");
        assertEquals(0, store.getTotalClickCount());
        assertEquals(0, store.getTrackedUserCount(), "emptied user entry removed");

        // dedup id was cleared on eviction, so the same id can be stored again
        assertTrue(store.addClick(click("u", 5, "A", "c1")));
    }

    @Test
    void keepsClicksIsolatedPerUser() {
        ClickStateStore store = new ClickStateStore();
        store.addClick(click("alice", 5, "A", "ca"));
        store.addClick(click("bob", 6, "B", "cb"));

        assertEquals("ca", store.findAttributableClick("alice", at(10)).getClickId());
        assertEquals("cb", store.findAttributableClick("bob", at(10)).getClickId());
        assertEquals(2, store.getTrackedUserCount());
        assertEquals(2, store.getTotalClickCount());
    }

    @Test
    void clickExactlyAtPageViewTimeIsAttributable() {
        ClickStateStore store = new ClickStateStore();
        store.addClick(click("u", 10, "A", "c1")); // click at 12:10
        assertEquals("c1", store.findAttributableClick("u", at(10)).getClickId(),
                "a click at the same instant as the page view counts as prior (floor is inclusive)");
    }
}
