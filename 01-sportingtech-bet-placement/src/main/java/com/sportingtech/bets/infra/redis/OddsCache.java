package com.sportingtech.bets.infra.redis;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Component;

import java.math.BigDecimal;
import java.time.Duration;
import java.util.Optional;

/**
 * Redis cache for current odds. Read-side optimisation only —
 * writes (placement) revalidate odds against Postgres, not against the cache.
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class OddsCache {

    private final StringRedisTemplate redis;
    private final ObjectMapper mapper;

    @Value("${bets.odds.cache-ttl-seconds:60}")
    private long ttlSeconds;

    public record CachedPrice(BigDecimal price, long version, boolean suspended) {}

    public Optional<CachedPrice> get(long eventId, long marketId, long selectionId) {
        String key = key(eventId, marketId, selectionId);
        String json = redis.opsForValue().get(key);
        if (json == null) return Optional.empty();
        try {
            return Optional.of(mapper.readValue(json, CachedPrice.class));
        } catch (JsonProcessingException e) {
            log.warn("corrupt odds cache for {}: {}", key, e.getMessage());
            redis.delete(key);
            return Optional.empty();
        }
    }

    public void put(long eventId, long marketId, long selectionId, CachedPrice price) {
        try {
            redis.opsForValue().set(
                    key(eventId, marketId, selectionId),
                    mapper.writeValueAsString(price),
                    Duration.ofSeconds(ttlSeconds));
        } catch (JsonProcessingException e) {
            log.error("cannot serialise odds for cache", e);
        }
    }

    public void evict(long eventId, long marketId, long selectionId) {
        redis.delete(key(eventId, marketId, selectionId));
    }

    private static String key(long eventId, long marketId, long selectionId) {
        return "odds:" + eventId + ":" + marketId + ":" + selectionId;
    }
}
