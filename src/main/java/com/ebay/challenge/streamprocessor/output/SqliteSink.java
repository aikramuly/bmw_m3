package com.ebay.challenge.streamprocessor.output;

import com.ebay.challenge.streamprocessor.core.Sink;
import com.ebay.challenge.streamprocessor.model.AttributedPageView;
import lombok.extern.slf4j.Slf4j;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;

/**
 * Durable, idempotent output sink backed by SQLite.
 *
 * <p>The table's primary key is {@code page_view_id}, and writes use
 * {@code INSERT ... ON CONFLICT DO NOTHING}. Re-processing the same page view after a
 * crash/restart is therefore a no-op, which is what turns at-least-once delivery into
 * exactly-once <i>output</i>.
 *
 * <p><b>Concurrency:</b> this is the one resource shared by all shard workers (it is the
 * durability boundary, not join state). Writes are {@code synchronized} on a single
 * connection — simple and clearly correct at challenge scale. To remove even this
 * contention, give each partition its own SQLite file or use a server-based DB
 * (see capacity/scaling notes).
 */
@Slf4j
public class SqliteSink implements Sink, AutoCloseable {

    private static final String CREATE_TABLE = """
            CREATE TABLE IF NOT EXISTS attributed_page_view (
                page_view_id           TEXT PRIMARY KEY,
                user_id                TEXT NOT NULL,
                event_time             TEXT NOT NULL,
                url                    TEXT,
                attributed_campaign_id TEXT,
                attributed_click_id    TEXT
            )
            """;

    private static final String INSERT = """
            INSERT INTO attributed_page_view
                (page_view_id, user_id, event_time, url, attributed_campaign_id, attributed_click_id)
            VALUES (?, ?, ?, ?, ?, ?)
            ON CONFLICT(page_view_id) DO NOTHING
            """;

    private final Connection connection;

    public SqliteSink(String jdbcUrl) {
        try {
            this.connection = DriverManager.getConnection(jdbcUrl);
            try (Statement st = connection.createStatement()) {
                st.execute(CREATE_TABLE);
            }
            log.info("SqliteSink ready at {}", jdbcUrl);
        } catch (SQLException e) {
            throw new IllegalStateException("Failed to initialize SqliteSink at " + jdbcUrl, e);
        }
    }

    @Override
    public synchronized void write(AttributedPageView record) throws SQLException {
        try (PreparedStatement ps = connection.prepareStatement(INSERT)) {
            ps.setString(1, record.getPageViewId());
            ps.setString(2, record.getUserId());
            ps.setString(3, record.getEventTime().toString());
            ps.setString(4, record.getUrl());
            ps.setString(5, record.getAttributedCampaignId());
            ps.setString(6, record.getAttributedClickId());
            ps.executeUpdate();
        }
    }

    /** Row count in the output table (verification / metrics). */
    public synchronized long count() {
        try (Statement st = connection.createStatement();
             ResultSet rs = st.executeQuery("SELECT COUNT(*) FROM attributed_page_view")) {
            return rs.next() ? rs.getLong(1) : 0L;
        } catch (SQLException e) {
            throw new IllegalStateException("Failed to count output rows", e);
        }
    }

    @Override
    public synchronized void close() throws SQLException {
        connection.close();
    }
}
