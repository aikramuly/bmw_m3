package com.ebay.challenge.streamprocessor.consumer;

import com.ebay.challenge.streamprocessor.core.CommitHandle;
import com.ebay.challenge.streamprocessor.core.EventEnvelope;
import com.ebay.challenge.streamprocessor.core.OffsetManager;
import com.ebay.challenge.streamprocessor.core.StreamEvent;
import com.ebay.challenge.streamprocessor.model.AdClickEvent;
import com.ebay.challenge.streamprocessor.model.PageViewEvent;
import com.ebay.challenge.streamprocessor.worker.ShardRouter;
import com.fasterxml.jackson.databind.ObjectMapper;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;

import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Layer 1 (ingestion). Kafka listeners deserialize records and hand them to the
 * {@link ShardRouter}; they do NOT run join logic and do NOT acknowledge here.
 *
 * <p>The offset is committed later, from the shard worker, after the derived output is durable —
 * routed through {@link OffsetManager} (for contiguous ordering) and {@link KafkaAckRegistry}
 * (which holds the {@link Acknowledgment} until its turn). This is what keeps offset commits
 * strictly behind durable output.
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class StreamConsumer {

    private final ShardRouter router;
    private final OffsetManager offsetManager;
    private final KafkaAckRegistry ackRegistry;
    private final ObjectMapper objectMapper;

    /** Partitions already seeded into the OffsetManager (first delivered offset == committed+1). */
    private final Set<String> seeded = ConcurrentHashMap.newKeySet();

    @KafkaListener(
            topics = "${kafka.topics.ad-clicks:ad_clicks}",
            groupId = "${kafka.consumer.group-id:stream-processor-group}",
            containerFactory = "adClickListenerContainerFactory"
    )
    public void consumeAdClick(ConsumerRecord<String, String> record, Acknowledgment acknowledgment) throws Exception {
        AdClickEvent click = objectMapper.readValue(record.value(), AdClickEvent.class);
        dispatch(record, acknowledgment, click);
    }

    @KafkaListener(
            topics = "${kafka.topics.page-views:page_views}",
            groupId = "${kafka.consumer.group-id:stream-processor-group}",
            containerFactory = "pageViewListenerContainerFactory"
    )
    public void consumePageView(ConsumerRecord<String, String> record, Acknowledgment acknowledgment) throws Exception {
        PageViewEvent pageView = objectMapper.readValue(record.value(), PageViewEvent.class);
        dispatch(record, acknowledgment, pageView);
    }

    private void dispatch(ConsumerRecord<String, String> record, Acknowledgment ack, StreamEvent event) {
        String topic = record.topic();
        int partition = record.partition();
        long offset = record.offset();

        // First record after (re)assignment defines the contiguous start for this partition.
        if (seeded.add(topic + "-" + partition)) {
            offsetManager.seek(topic, partition, offset);
        }

        ackRegistry.register(topic, partition, offset, ack);
        CommitHandle handle = offsetManager.handleFor(topic, partition, offset);
        router.route(new EventEnvelope(topic, partition, offset, event, handle));
    }
}
