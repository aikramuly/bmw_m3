package com.bmw.m3.streamprocessor.worker;

import com.bmw.m3.streamprocessor.core.EventEnvelope;
import com.bmw.m3.streamprocessor.core.Sink;
import com.bmw.m3.streamprocessor.engine.JoinEngine;
import com.bmw.m3.streamprocessor.state.ClickStateStore;
import com.bmw.m3.streamprocessor.state.WatermarkTracker;
import lombok.extern.slf4j.Slf4j;

import java.time.Duration;
import java.util.Arrays;
import java.util.List;

/**
 * Owns the shard workers and routes every incoming event to the worker responsible for its
 * partition. Routing is purely {@code partition -> shard}; because the source keys records by
 * {@code user_id}, a user's clicks and page views always share a partition and therefore a
 * single worker — which is what lets each worker keep private, lock-free state.
 */
@Slf4j
public class ShardRouter {

    private final int shardCount;
    private final ShardWorker[] workers;

    public ShardRouter(int shardCount, Duration allowedLateness, Sink sink, long idleFlushMillis) {
        this.shardCount = shardCount;
        this.workers = new ShardWorker[shardCount];
        for (int shard = 0; shard < shardCount; shard++) {
            ClickStateStore store = new ClickStateStore();
            WatermarkTracker clickWatermark = new WatermarkTracker(allowedLateness);
            JoinEngine engine = new JoinEngine(shard, store, clickWatermark, sink);
            workers[shard] = new ShardWorker(shard, engine, idleFlushMillis);
        }
        log.info("ShardRouter created with {} shards, allowed lateness {}, idle-flush {}ms",
                shardCount, allowedLateness, idleFlushMillis);
    }

    public void start() {
        for (ShardWorker w : workers) {
            w.start();
        }
    }

    /** Dispatch an event to its shard worker. Thread-safe; callable from many ingestion threads. */
    public void route(EventEnvelope envelope) {
        int shard = Math.floorMod(envelope.partition(), shardCount);
        workers[shard].submit(new WorkerTask.EventTask(envelope));
    }

    /**
     * End-of-stream: tell every worker to finalize its watermark and flush the tail, then wait
     * until all workers are idle. Call only when the input is genuinely exhausted.
     */
    public void finishAndDrain(Duration timeout) {
        for (ShardWorker w : workers) {
            w.submit(new WorkerTask.FinishTask());
        }
        awaitIdle(timeout);
    }

    /** Block until every worker has processed all submitted tasks, or the timeout elapses. */
    public boolean awaitIdle(Duration timeout) {
        long deadline = System.nanoTime() + timeout.toNanos();
        while (System.nanoTime() < deadline) {
            if (allIdle()) {
                return true;
            }
            try {
                Thread.sleep(5);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return allIdle();
            }
        }
        return allIdle();
    }

    private boolean allIdle() {
        for (ShardWorker w : workers) {
            if (!w.isIdle()) {
                return false;
            }
        }
        return true;
    }

    /** Hard stop (shutdown / crash simulation): stops threads without draining buffers. */
    public void stop() {
        for (ShardWorker w : workers) {
            w.stop();
        }
    }

    public int getShardCount() {
        return shardCount;
    }

    public List<JoinEngine> getEngines() {
        return Arrays.stream(workers).map(ShardWorker::getEngine).toList();
    }
}
