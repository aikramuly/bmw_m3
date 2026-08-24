package com.ebay.challenge.streamprocessor.worker;

import com.ebay.challenge.streamprocessor.core.EventEnvelope;

/**
 * A unit of work placed on a {@link ShardWorker}'s inbox. Both data and control tasks flow
 * through the same queue so control (e.g. end-of-stream drain) is executed on the worker
 * thread, preserving the thread-confinement of the shard's state.
 */
public sealed interface WorkerTask permits WorkerTask.EventTask, WorkerTask.FinishTask {

    /** A source event to process. */
    record EventTask(EventEnvelope envelope) implements WorkerTask { }

    /** End-of-stream signal: finalize the watermark and flush all buffered page views. */
    record FinishTask() implements WorkerTask { }
}
