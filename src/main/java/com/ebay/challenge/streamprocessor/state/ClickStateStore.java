package com.ebay.challenge.streamprocessor.state;

import com.ebay.challenge.streamprocessor.model.AdClickEvent;
import lombok.extern.slf4j.Slf4j;

import java.time.Duration;
import java.time.Instant;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.NavigableMap;
import java.util.Set;
import java.util.TreeMap;

/**
 * Per-shard store of recent ad clicks, keyed by {@code user_id} and sorted by event time,
 * supporting the 30-minute "latest prior click" attribution query.
 *
 * <p><b>Concurrency:</b> thread-confined — owned and touched by exactly one shard worker
 * thread. No locks, plain {@link HashMap}/{@link TreeMap}. This is why the sharded design
 * needs no synchronization on business state.
 *
 * <p><b>Assumption:</b> at most one distinct click per user per exact instant. The challenge
 * data never produces two different clicks for the same user at the same millisecond; if it
 * did, the later arrival would overwrite the earlier at that instant.
 */
@Slf4j
public class ClickStateStore {

    /** Clicks within this window before a page view can be attributed. */
    public static final Duration ATTRIBUTION_WINDOW = Duration.ofMinutes(30);

    /** userId -> (eventTime -> click), sorted ascending by event time for range/floor queries. */
    private final Map<String, NavigableMap<Instant, AdClickEvent>> clicksByUser = new HashMap<>();

    /** Seen click ids for idempotent dedup of duplicate deliveries. */
    private final Set<String> seenClickIds = new HashSet<>();

    /**
     * Store a click for later attribution. Duplicates (same {@code click_id}) are ignored so
     * re-delivery after a crash does not corrupt state or produce a second attribution.
     *
     * @return {@code true} if newly stored, {@code false} if it was a duplicate
     */
    public boolean addClick(AdClickEvent click) {
        if (!seenClickIds.add(click.getClickId())) {
            log.debug("Ignoring duplicate click {}", click.getClickId());
            return false;
        }
        clicksByUser
                .computeIfAbsent(click.getUserId(), k -> new TreeMap<>())
                .put(click.getEventTime(), click);
        return true;
    }

    /**
     * Most recent click for {@code userId} whose event time falls in
     * {@code [pageViewTime - 30min, pageViewTime]}, or {@code null} if none.
     */
    public AdClickEvent findAttributableClick(String userId, Instant pageViewTime) {
        NavigableMap<Instant, AdClickEvent> clicks = clicksByUser.get(userId);
        if (clicks == null) {
            return null;
        }
        Map.Entry<Instant, AdClickEvent> latest = clicks.floorEntry(pageViewTime);
        if (latest == null) {
            return null;
        }
        Instant windowStart = pageViewTime.minus(ATTRIBUTION_WINDOW);
        if (latest.getKey().isBefore(windowStart)) {
            return null; // newest prior click is older than 30 minutes
        }
        return latest.getValue();
    }

    /**
     * Evict clicks with event time strictly before {@code cutoffTime} to bound memory.
     * Removes emptied user entries and their dedup ids. Returns the number evicted.
     */
    public int evictOldClicks(Instant cutoffTime) {
        int evicted = 0;
        var userIterator = clicksByUser.entrySet().iterator();
        while (userIterator.hasNext()) {
            Map.Entry<String, NavigableMap<Instant, AdClickEvent>> entry = userIterator.next();
            NavigableMap<Instant, AdClickEvent> old = entry.getValue().headMap(cutoffTime, false);
            for (AdClickEvent click : old.values()) {
                seenClickIds.remove(click.getClickId());
                evicted++;
            }
            old.clear();
            if (entry.getValue().isEmpty()) {
                userIterator.remove();
            }
        }
        if (evicted > 0) {
            log.debug("Evicted {} clicks older than {}", evicted, cutoffTime);
        }
        return evicted;
    }

    /** Total clicks currently held across all users (for metrics / state-size reporting). */
    public long getTotalClickCount() {
        long total = 0;
        for (NavigableMap<Instant, AdClickEvent> clicks : clicksByUser.values()) {
            total += clicks.size();
        }
        return total;
    }

    /** Number of distinct users currently holding click state (for metrics). */
    public int getTrackedUserCount() {
        return clicksByUser.size();
    }
}
