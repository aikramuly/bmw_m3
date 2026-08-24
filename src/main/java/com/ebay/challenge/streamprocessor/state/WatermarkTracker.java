package com.ebay.challenge.streamprocessor.state;

import java.time.Duration;
import java.time.Instant;

/**
 * Event-time watermark for a single stream within a single shard.
 *
 * <p><b>Concurrency:</b> thread-confined. Each shard worker owns its own instances and is
 * the only thread that touches them, so no synchronization is required (this is the core of
 * the lock-free sharded design).
 *
 * <p><b>Watermark rule (concrete, not hand-waved):</b> with bounded out-of-orderness of
 * {@code allowedLateness}, the watermark is
 * <pre>{@code   watermark = maxEventTimeSeen - allowedLateness }</pre>
 * It advances monotonically because {@code maxEventTimeSeen} only moves forward. An event is
 * <i>too late</i> when its event time is strictly before the current watermark: by then we
 * may already have acted on the window it belongs to, so it can no longer change any output.
 */
public class WatermarkTracker {

    private final Duration allowedLateness;

    /** Largest event time observed so far; null until the first event. */
    private Instant maxEventTime;

    /** Once finished (end of stream / drain), the watermark jumps to {@link Instant#MAX}. */
    private boolean finished;

    public WatermarkTracker(Duration allowedLateness) {
        this.allowedLateness = allowedLateness;
    }

    /** Incorporate an observed event time, advancing the watermark monotonically. */
    public void observe(Instant eventTime) {
        if (maxEventTime == null || eventTime.isAfter(maxEventTime)) {
            maxEventTime = eventTime;
        }
    }

    /**
     * Current watermark: {@code maxEventTimeSeen - allowedLateness}, or {@link Instant#MIN}
     * if nothing has been observed yet, or {@link Instant#MAX} once {@link #finish()} was called.
     */
    public Instant watermark() {
        if (finished) {
            return Instant.MAX;
        }
        if (maxEventTime == null) {
            return Instant.MIN;
        }
        return maxEventTime.minus(allowedLateness);
    }

    /**
     * True if the event is beyond the allowed lateness and must be dropped / dead-lettered.
     * An event exactly at the watermark is still on time.
     */
    public boolean isTooLate(Instant eventTime) {
        return eventTime.isBefore(watermark());
    }

    /**
     * Signal that no further events will arrive on this stream (end of a bounded source or
     * graceful drain). The watermark jumps to {@link Instant#MAX} so any buffered work that
     * was waiting on this stream can be flushed. This is how idle/finished partitions release
     * their tail; continuous production streams advance the watermark naturally instead.
     */
    public void finish() {
        this.finished = true;
    }

    public Duration getAllowedLateness() {
        return allowedLateness;
    }
}
