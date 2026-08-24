package com.ebay.challenge.streamprocessor.core;

import lombok.extern.slf4j.Slf4j;

import java.util.Map;
import java.util.TreeSet;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Turns per-event, out-of-order "this offset is finalized" signals into safe, in-order offset
 * commits.
 *
 * <p>The engine finalizes offsets out of order (page views emit by watermark, clicks commit on
 * eviction — neither follows offset order). Committing an offset before an earlier one is still
 * outstanding would lose the earlier event on restart. So this manager commits only the highest
 * <i>contiguous</i> finalized prefix per {@code (topic, partition)}: offset {@code N} is
 * committed only once {@code 0..N} are all finalized.
 *
 * <p><b>Concurrency:</b> each {@code (topic, partition)} is finalized by exactly one worker
 * thread (shard == partition), so per-partition state is effectively single-threaded; the small
 * {@code synchronized} block only guards against concurrent {@link #seek} during setup and
 * publishes state safely.
 */
@Slf4j
public class OffsetManager {

    /** Sink for committed offsets: commit "everything through {@code offset}" for a partition. */
    @FunctionalInterface
    public interface Committer {
        void commit(String topic, int partition, long offset);
    }

    private record PartitionKey(String topic, int partition) { }

    private static final class PartitionState {
        long nextExpected;              // next offset needed to extend the contiguous prefix
        long lastCommitted = -1;
        final TreeSet<Long> finalizedAhead = new TreeSet<>(); // finalized but blocked by a gap
    }

    private final Committer committer;
    private final Map<PartitionKey, PartitionState> states = new ConcurrentHashMap<>();

    public OffsetManager(Committer committer) {
        this.committer = committer;
    }

    /**
     * Set the first offset to expect for a partition (used on restart: {@code lastCommitted + 1}).
     * Offsets below this are treated as already committed.
     */
    public void seek(String topic, int partition, long nextOffset) {
        PartitionState ps = states.computeIfAbsent(new PartitionKey(topic, partition), k -> new PartitionState());
        synchronized (ps) {
            ps.nextExpected = nextOffset;
            ps.lastCommitted = nextOffset - 1;
        }
    }

    /** A {@link CommitHandle} that finalizes exactly this record's offset when fired. */
    public CommitHandle handleFor(String topic, int partition, long offset) {
        return () -> finalizeOffset(topic, partition, offset);
    }

    /**
     * Record that a record's output/side effects are durable. Advances and commits the
     * contiguous prefix if this fills the next gap. Idempotent: re-finalizing an already
     * committed offset is ignored.
     */
    public void finalizeOffset(String topic, int partition, long offset) {
        PartitionState ps = states.computeIfAbsent(new PartitionKey(topic, partition), k -> new PartitionState());
        synchronized (ps) {
            if (offset < ps.nextExpected) {
                return; // already committed (e.g. duplicate finalize after replay)
            }
            ps.finalizedAhead.add(offset);
            boolean advanced = false;
            while (ps.finalizedAhead.remove(ps.nextExpected)) {
                ps.nextExpected++;
                advanced = true;
            }
            if (advanced) {
                ps.lastCommitted = ps.nextExpected - 1;
                committer.commit(topic, partition, ps.lastCommitted);
            }
        }
    }

    /** Highest committed offset for a partition, or {@code -1} if none. */
    public long committedOffset(String topic, int partition) {
        PartitionState ps = states.get(new PartitionKey(topic, partition));
        if (ps == null) {
            return -1;
        }
        synchronized (ps) {
            return ps.lastCommitted;
        }
    }
}
