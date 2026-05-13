package com.sportingtech.bets.infra.kafka;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.sportingtech.bets.domain.Selection;
import com.sportingtech.bets.infra.redis.OddsCache;
import com.sportingtech.bets.repository.SelectionRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

import java.math.BigDecimal;

/**
 * Consumes odds changes (typically from system 03) and:
 *   1. Persists the new price as the source of truth in Postgres.
 *   2. Updates the Redis cache for placement-time fast lookup.
 *
 * <p>Idempotent: only applies updates whose version is strictly newer.
 * Manual ack so we don't lose messages on a deserialisation crash.
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class OddsChangeListener {

    private final SelectionRepository selections;
    private final OddsCache cache;
    private final ObjectMapper mapper;

    @KafkaListener(topics = KafkaTopics.ODDS_CHANGED, groupId = "${spring.kafka.consumer.group-id}")
    @Transactional
    public void onOddsChanged(ConsumerRecord<String, String> rec, Acknowledgment ack) {
        try {
            JsonNode n = mapper.readTree(rec.value());
            long eventId    = n.get("eventId").asLong();
            long marketId   = n.get("marketId").asLong();
            long selectionId = n.get("selectionId").asLong();
            BigDecimal price = new BigDecimal(n.get("price").asText());
            long version    = n.get("version").asLong();
            boolean suspended = n.get("suspended").asBoolean(false);

            Selection s = selections.findById(selectionId).orElse(null);
            if (s != null && s.getCurrentVersion() < version) {
                s.setCurrentPrice(price);
                s.setCurrentVersion(version);
                s.setSuspended(suspended);
                cache.put(eventId, marketId, selectionId,
                        new OddsCache.CachedPrice(price, version, suspended));
                log.debug("odds updated selection={} version={} price={}", selectionId, version, price);
            }
            ack.acknowledge();
        } catch (Exception e) {
            log.error("failed to apply odds change at offset {}: {}", rec.offset(), e.getMessage());
            // Don't ack — Spring Kafka error handler / DLQ takes over.
            throw new RuntimeException(e);
        }
    }
}
