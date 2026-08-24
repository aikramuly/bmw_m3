package com.bmw.m3.streamprocessor.config;

import com.bmw.m3.streamprocessor.consumer.KafkaAckRegistry;
import com.bmw.m3.streamprocessor.core.OffsetManager;
import com.bmw.m3.streamprocessor.core.Sink;
import com.bmw.m3.streamprocessor.output.SqliteSink;
import com.bmw.m3.streamprocessor.worker.ShardRouter;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.context.ApplicationListener;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.time.Duration;

/**
 * Builds the transport-agnostic processing core (sink, shard router, offset manager) as Spring
 * beans and starts/stops the workers with the application lifecycle. The Kafka listeners feed
 * this core; the exact same classes are driven by the in-memory harness in tests.
 */
@Slf4j
@Configuration
public class ProcessingConfig {

    @Value("${processing.shards:8}")
    private int shards;

    @Value("${watermark.allowed-lateness-minutes:2}")
    private int allowedLatenessMinutes;

    @Value("${sink.sqlite-url:jdbc:sqlite:attributed_page_views.db}")
    private String sqliteUrl;

    /** Flush buffered page views after this many ms of shard inactivity (idle-partition tail). */
    @Value("${processing.idle-flush-ms:5000}")
    private long idleFlushMs;

    @Bean
    public Sink sink() {
        return new SqliteSink(sqliteUrl);
    }

    @Bean
    public ShardRouter shardRouter(Sink sink) {
        int lateness = Math.min(allowedLatenessMinutes, 15); // spec cap
        return new ShardRouter(shards, Duration.ofMinutes(lateness), sink, idleFlushMs);
    }

    @Bean
    public OffsetManager offsetManager(KafkaAckRegistry ackRegistry) {
        return new OffsetManager(ackRegistry::commitThrough);
    }

    /** Start workers once the context is ready; stop them on shutdown. */
    @Bean
    public ApplicationListener<ApplicationReadyEvent> processorStarter(ShardRouter router) {
        return event -> {
            router.start();
            Runtime.getRuntime().addShutdownHook(new Thread(router::stop, "router-shutdown"));
            log.info("Shard router started with {} shards", shards);
        };
    }
}
