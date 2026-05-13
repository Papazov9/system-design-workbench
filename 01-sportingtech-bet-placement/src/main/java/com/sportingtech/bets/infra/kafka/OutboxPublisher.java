package com.sportingtech.bets.infra.kafka;

import com.sportingtech.bets.infra.outbox.OutboxEvent;
import com.sportingtech.bets.repository.OutboxRepository;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import jakarta.annotation.PostConstruct;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

import java.time.Clock;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.TimeUnit;

/**
 * Polls the outbox table at {@code bets.outbox.poll-interval-ms} and publishes
 * unpublished events to Kafka. Uses {@code SELECT … FOR UPDATE SKIP LOCKED} so
 * multiple instances scale horizontally without fighting over rows (foundations §2).
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class OutboxPublisher {

    private final OutboxRepository outbox;
    private final KafkaTemplate<String, Object> kafka;
    private final MeterRegistry metrics;
    private final Clock clock;

    private Counter published;
    private Counter failed;
    private Timer  publishLatency;

    @Value("${bets.outbox.batch-size:200}")
    private int batchSize;

    @PostConstruct
    void initMetrics() {
        published      = metrics.counter("bets_outbox_published_total");
        failed         = metrics.counter("bets_outbox_publish_failed_total");
        publishLatency = metrics.timer("bets_outbox_publish_latency");
    }

    @Scheduled(fixedDelayString = "${bets.outbox.poll-interval-ms:100}")
    @Transactional
    public void publishBatch() {
        List<OutboxEvent> batch = outbox.lockUnpublished(batchSize);
        if (batch.isEmpty()) return;

        long start = System.nanoTime();
        for (OutboxEvent e : batch) publishOne(e);
        publishLatency.record(System.nanoTime() - start, TimeUnit.NANOSECONDS);
    }

    private void publishOne(OutboxEvent e) {
        try {
            String topic = KafkaTopics.topicFor(e.getEventType());
            kafka.send(topic, e.getAggregateId(), e.getPayload())
                 .get(Duration.ofSeconds(2).toMillis(), TimeUnit.MILLISECONDS);
            e.setPublishedAt(clock.instant());
            published.increment();
        } catch (Exception ex) {
            failed.increment();
            // Leave row unpublished — next tick retries. Don't rethrow; one bad row
            // shouldn't block the rest of the batch.
            log.warn("publish failed id={} type={}: {}", e.getId(), e.getEventType(), ex.getMessage());
        }
    }
}
