package com.ebay.challenge.streamprocessor.worker;

import com.ebay.challenge.streamprocessor.core.EventEnvelope;
import com.ebay.challenge.streamprocessor.engine.JoinEngine;
import com.ebay.challenge.streamprocessor.model.AdClickEvent;
import com.ebay.challenge.streamprocessor.model.PageViewEvent;
import lombok.extern.slf4j.Slf4j;

import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

/**
 * A single-threaded shard worker: the only thread that ever touches its {@link JoinEngine},
 * making all join state thread-confined and lock-free.
 *
 * <p>Ingestion threads hand work in via {@link #submit} (the inbox {@link BlockingQueue} is the
 * one concurrent hand-off point). The worker thread pulls tasks in FIFO order and dispatches
 * them, so events from any one source partition are processed in offset order.
 */
@Slf4j
public class ShardWorker {

    private final int shardId;
    private final JoinEngine engine;
    private final BlockingQueue<WorkerTask> inbox = new LinkedBlockingQueue<>();

    private final AtomicLong submitted = new AtomicLong();
    private final AtomicLong processed = new AtomicLong();

    private volatile boolean running;
    private Thread thread;

    public ShardWorker(int shardId, JoinEngine engine) {
        this.shardId = shardId;
        this.engine = engine;
    }

    public void start() {
        running = true;
        thread = new Thread(this::runLoop, "shard-worker-" + shardId);
        thread.start();
    }

    /** Enqueue a task. Safe to call from multiple ingestion threads concurrently. */
    public void submit(WorkerTask task) {
        submitted.incrementAndGet();
        inbox.add(task);
    }

    private void runLoop() {
        log.info("Shard worker {} started", shardId);
        while (running || !inbox.isEmpty()) {
            WorkerTask task;
            try {
                task = inbox.poll(100, TimeUnit.MILLISECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                break;
            }
            if (task == null) {
                continue;
            }
            try {
                dispatch(task);
            } catch (Exception e) {
                // Offset was not committed for this task, so it will replay on restart.
                // Fail fast to surface the problem; production would add bounded retry + DLQ.
                log.error("Shard worker {} failed on task {}; stopping", shardId, task, e);
                running = false;
                break;
            } finally {
                processed.incrementAndGet();
            }
        }
        log.info("Shard worker {} stopped", shardId);
    }

    private void dispatch(WorkerTask task) throws Exception {
        switch (task) {
            case WorkerTask.EventTask(EventEnvelope env) -> {
                switch (env.payload()) {
                    case AdClickEvent click -> {
                        click.setPartition(env.partition());
                        click.setOffset(env.offset());
                        engine.processClick(click, env.commitHandle());
                    }
                    case PageViewEvent pv -> {
                        pv.setPartition(env.partition());
                        pv.setOffset(env.offset());
                        engine.processPageView(pv, env.commitHandle());
                    }
                    default -> log.warn("Shard worker {} got unknown payload {}", shardId, env.payload());
                }
            }
            case WorkerTask.FinishTask() -> engine.drainAndFinish();
        }
    }

    /** True when every submitted task has been processed. */
    public boolean isIdle() {
        return submitted.get() == processed.get();
    }

    /** Stop the worker thread. Does NOT drain — used for shutdown and crash simulation. */
    public void stop() {
        running = false;
        if (thread != null) {
            thread.interrupt();
            try {
                thread.join(TimeUnit.SECONDS.toMillis(5));
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
    }

    public int getShardId() {
        return shardId;
    }

    public JoinEngine getEngine() {
        return engine;
    }
}
