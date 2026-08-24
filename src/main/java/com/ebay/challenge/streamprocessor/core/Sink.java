package com.ebay.challenge.streamprocessor.core;

import com.ebay.challenge.streamprocessor.model.AttributedPageView;

/**
 * Durable output destination for attributed page views.
 *
 * <p>Contract: {@link #write} must have durably persisted the record (or thrown) before
 * it returns. The offset for the source event is committed only after {@code write}
 * returns successfully, so a durable, idempotent {@code write} yields exactly-once output
 * on an at-least-once source. Implementations must be idempotent on {@code page_view_id}.
 */
public interface Sink {

    /**
     * Durably write one attributed page view. Idempotent on {@code page_view_id}:
     * re-writing the same id after a crash/restart must not produce a duplicate.
     *
     * @throws Exception if the write did not durably succeed (offset must not be committed)
     */
    void write(AttributedPageView record) throws Exception;
}
