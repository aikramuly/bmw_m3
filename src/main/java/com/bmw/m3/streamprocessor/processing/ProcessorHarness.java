package com.bmw.m3.streamprocessor.processing;

import com.bmw.m3.streamprocessor.core.CommitHandle;
import com.bmw.m3.streamprocessor.core.EventEnvelope;
import com.bmw.m3.streamprocessor.core.OffsetManager;
import com.bmw.m3.streamprocessor.core.OffsetStore;
import com.bmw.m3.streamprocessor.core.Sink;
import com.bmw.m3.streamprocessor.core.Source;
import com.bmw.m3.streamprocessor.core.SourceRecord;
import com.bmw.m3.streamprocessor.engine.JoinEngine;
import com.bmw.m3.streamprocessor.worker.ShardRouter;
import lombok.extern.slf4j.Slf4j;

import java.time.Duration;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

/**
 * Wires a {@link Source} to the sharded {@link ShardRouter} through an {@link OffsetManager},
 * independent of Kafka. This is both the deterministic test harness and the engine used by the
 * demo {@code main}.
 *
 * <p><b>Restart semantics:</b> on construction it does nothing special; when
 * {@link #run(Source)} feeds records, any record whose offset is at or below the partition's
 * committed offset (from the supplied {@link OffsetStore}) is skipped — exactly what a Kafka
 * consumer does when it resumes from the last committed offset. A restart test therefore
 * reuses the same {@code OffsetStore} across two harness instances.
 */
@Slf4j
public class ProcessorHarness {

    private final ShardRouter router;
    private final OffsetManager offsetManager;
    private final OffsetStore offsetStore;
    private final Duration drainTimeout;
    private final Set<PartitionKey> seeked = new HashSet<>();

    private record PartitionKey(String topic, int partition) { }

    public ProcessorHarness(int shards, Duration allowedLateness, Sink sink, OffsetStore offsetStore) {
        // Idle-flush disabled in the harness: tests drive completion with an explicit drain.
        this.router = new ShardRouter(shards, allowedLateness, sink, 0L);
        this.offsetStore = offsetStore;
        this.offsetManager = new OffsetManager(offsetStore::commit);
        this.drainTimeout = Duration.ofSeconds(30);
    }

    /**
     * Process a bounded source to completion: start workers, feed all records (skipping already
     * committed offsets), then drain the tail and stop. Idempotent per committed offset, so
     * calling twice with the same source and shared {@code OffsetStore} yields the same output.
     */
    public void run(Source source) {
        router.start();
        try {
            for (SourceRecord record : source.readAll()) {
                feed(record);
            }
            router.finishAndDrain(drainTimeout);
        } finally {
            router.stop();
        }
    }

    /**
     * Feed records without draining, then stop abruptly — used to simulate a crash mid-stream.
     * Offsets committed so far survive in the {@link OffsetStore}; buffered/unemitted work does not.
     */
    public void runWithoutDraining(List<SourceRecord> records, int stopAfter) {
        router.start();
        try {
            int fed = 0;
            for (SourceRecord record : records) {
                if (fed++ >= stopAfter) {
                    break;
                }
                feed(record);
            }
            router.awaitIdle(drainTimeout);
        } finally {
            router.stop(); // no finishAndDrain: mimics a crash
        }
    }

    private void feed(SourceRecord record) {
        PartitionKey key = new PartitionKey(record.topic(), record.partition());
        if (seeked.add(key)) {
            offsetManager.seek(record.topic(), record.partition(),
                    offsetStore.lastCommitted(record.topic(), record.partition()) + 1);
        }
        if (record.offset() <= offsetStore.lastCommitted(record.topic(), record.partition())) {
            return; // already processed before the (simulated) restart
        }
        CommitHandle handle = offsetManager.handleFor(record.topic(), record.partition(), record.offset());
        router.route(new EventEnvelope(record.topic(), record.partition(), record.offset(), record.payload(), handle));
    }

    public List<JoinEngine> engines() {
        return router.getEngines();
    }
}
