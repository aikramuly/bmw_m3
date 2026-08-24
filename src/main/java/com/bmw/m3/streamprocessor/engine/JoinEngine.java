package com.bmw.m3.streamprocessor.engine;

import com.bmw.m3.streamprocessor.core.CommitHandle;
import com.bmw.m3.streamprocessor.core.Sink;
import com.bmw.m3.streamprocessor.model.AdClickEvent;
import com.bmw.m3.streamprocessor.model.AttributedPageView;
import com.bmw.m3.streamprocessor.model.PageViewEvent;
import com.bmw.m3.streamprocessor.state.ClickStateStore;
import com.bmw.m3.streamprocessor.state.WatermarkTracker;
import lombok.extern.slf4j.Slf4j;

import java.time.Instant;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.NavigableMap;
import java.util.TreeMap;

/**
 * Per-shard windowed attribution join between page views and ad clicks.
 *
 * <p><b>Not a Spring singleton.</b> One instance exists per shard (partition) and is owned by
 * exactly one worker thread, so all state here is thread-confined and lock-free.
 *
 * <h2>Emit strategy: emit-once after the click watermark</h2>
 * A page view at event time {@code P} is buffered until the <i>click-stream</i> watermark
 * reaches {@code P}. At that point every click with event time {@code <= P} has either arrived
 * or is beyond allowed lateness (and was dropped), so the attribution is final and is emitted
 * exactly once. Page views are never dropped — each yields one output (attributed or null).
 *
 * <h2>Offset commit / recovery invariant</h2>
 * Offsets are committed only when an event is <i>finalized</i>:
 * <ul>
 *   <li>a page view — after its output is durably written;</li>
 *   <li>a click — after it is evicted, i.e. once the watermark has moved past
 *       {@code clickEventTime + 30min} so no un-emitted page view can still need it;</li>
 *   <li>a dropped (too-late) event — immediately.</li>
 * </ul>
 * This guarantees a click is committed only after every page view that could use it was
 * already emitted, so replay from committed offsets rebuilds exactly the state still needed —
 * no state snapshot required. Duplicate clicks/outputs on replay are absorbed by click-id
 * dedup and the idempotent sink.
 */
@Slf4j
public class JoinEngine {

    private final int shardId;
    private final ClickStateStore clickStore;
    private final WatermarkTracker clickWatermark;
    private final Sink sink;

    /** Page views waiting for the click watermark to reach their event time. */
    private final NavigableMap<Instant, List<Pending>> pendingPageViews = new TreeMap<>();

    /** Commit handles of stored clicks, keyed by event time, fired when the click is evicted. */
    private final NavigableMap<Instant, List<CommitHandle>> pendingClickCommits = new TreeMap<>();

    private long emittedCount;
    private long attributedCount;
    private long droppedCount;

    public JoinEngine(int shardId, ClickStateStore clickStore, WatermarkTracker clickWatermark, Sink sink) {
        this.shardId = shardId;
        this.clickStore = clickStore;
        this.clickWatermark = clickWatermark;
        this.sink = sink;
    }

    private record Pending(PageViewEvent pageView, CommitHandle commit) { }

    /**
     * Handle a click: drop if too late, else store it, advance the watermark, then flush any
     * page views the advanced watermark now unblocks, and evict clicks that fell out of scope.
     */
    public void processClick(AdClickEvent click, CommitHandle commit) throws Exception {
        if (clickWatermark.isTooLate(click.getEventTime())) {
            droppedCount++;
            log.info("[shard {}] dropping late click {} (event_time {} < watermark {})",
                    shardId, click.getClickId(), click.getEventTime(), clickWatermark.watermark());
            commit.commit(); // terminal decision: commit so it is not reprocessed forever
            return;
        }

        boolean added = clickStore.addClick(click);
        if (added) {
            pendingClickCommits.computeIfAbsent(click.getEventTime(), k -> new ArrayList<>()).add(commit);
        } else {
            commit.commit(); // duplicate: nothing stored, we are done with this offset
        }

        clickWatermark.observe(click.getEventTime());
        flushReadyPageViews();
        evict();
    }

    /**
     * Handle a page view: buffer it, then attempt to flush in case the current watermark has
     * already passed its event time (an out-of-order/late page view whose window is closed).
     */
    public void processPageView(PageViewEvent pageView, CommitHandle commit) throws Exception {
        pendingPageViews.computeIfAbsent(pageView.getEventTime(), k -> new ArrayList<>())
                .add(new Pending(pageView, commit));
        flushReadyPageViews();
    }

    /**
     * End-of-stream / graceful drain: finalize the watermark so all buffered page views emit,
     * then evict all remaining clicks (committing their offsets).
     */
    public void drainAndFinish() throws Exception {
        clickWatermark.finish();
        flushReadyPageViews();
        evict();
    }

    /**
     * Idle flush: emit every buffered page view now, attributing with whatever clicks are
     * currently in state. Used when a shard has received no new events for a while, so the tail
     * of a bounded/idle partition does not sit buffered forever. Unlike {@link #drainAndFinish}
     * it does not permanently finish the watermark, so processing continues normally if more
     * events arrive later (any such later click cannot retro-correct an already emitted view —
     * the emit-once tradeoff, acceptable for a partition past its lateness horizon).
     */
    public void flushIdle() throws Exception {
        Iterator<Map.Entry<Instant, List<Pending>>> it = pendingPageViews.entrySet().iterator();
        while (it.hasNext()) {
            List<Pending> bucket = it.next().getValue();
            while (!bucket.isEmpty()) {
                emit(bucket.get(0));
                bucket.remove(0);
            }
            it.remove();
        }
        evict();
    }

    /** Emit every buffered page view whose event time is at or below the current watermark. */
    private void flushReadyPageViews() throws Exception {
        Instant wm = clickWatermark.watermark();
        // headMap view is inclusive of wm; removals reflect back to the backing map.
        NavigableMap<Instant, List<Pending>> ready = pendingPageViews.headMap(wm, true);
        Iterator<Map.Entry<Instant, List<Pending>>> it = ready.entrySet().iterator();
        while (it.hasNext()) {
            List<Pending> bucket = it.next().getValue();
            // Drain the bucket item-by-item; if a write throws we stop, leaving the rest buffered.
            while (!bucket.isEmpty()) {
                emit(bucket.get(0));
                bucket.remove(0);
            }
            it.remove();
        }
    }

    private void emit(Pending pending) throws Exception {
        PageViewEvent pv = pending.pageView();
        AdClickEvent click = clickStore.findAttributableClick(pv.getUserId(), pv.getEventTime());

        AttributedPageView out = AttributedPageView.builder()
                .pageViewId(pv.getEventId())
                .userId(pv.getUserId())
                .eventTime(pv.getEventTime())
                .url(pv.getUrl())
                .attributedCampaignId(click == null ? null : click.getCampaignId())
                .attributedClickId(click == null ? null : click.getClickId())
                .build();

        sink.write(out);            // durable first ...
        pending.commit().commit();  // ... then commit the offset
        emittedCount++;
        if (click != null) {
            attributedCount++;
        }
        log.debug("[shard {}] emitted {} -> campaign {}", shardId, pv.getEventId(),
                click == null ? "none" : click.getCampaignId());
    }

    /** Evict clicks that can no longer affect any un-emitted page view, committing their offsets. */
    private void evict() {
        Instant wm = clickWatermark.watermark();
        if (wm.equals(Instant.MIN)) {
            return; // no clicks observed yet
        }
        Instant cutoff = wm.minus(ClickStateStore.ATTRIBUTION_WINDOW);

        NavigableMap<Instant, List<CommitHandle>> done = pendingClickCommits.headMap(cutoff, false);
        Iterator<Map.Entry<Instant, List<CommitHandle>>> it = done.entrySet().iterator();
        while (it.hasNext()) {
            for (CommitHandle h : it.next().getValue()) {
                h.commit();
            }
            it.remove();
        }
        clickStore.evictOldClicks(cutoff);
    }

    // --- metrics accessors (dashboard / tests) ---

    public int getShardId() {
        return shardId;
    }

    public long getEmittedCount() {
        return emittedCount;
    }

    public long getAttributedCount() {
        return attributedCount;
    }

    public long getDroppedCount() {
        return droppedCount;
    }

    public long getBufferedPageViewCount() {
        return pendingPageViews.values().stream().mapToLong(List::size).sum();
    }

    public long getStateClickCount() {
        return clickStore.getTotalClickCount();
    }

    public Instant getCurrentWatermark() {
        return clickWatermark.watermark();
    }
}
