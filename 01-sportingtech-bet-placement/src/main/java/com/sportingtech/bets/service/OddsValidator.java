package com.sportingtech.bets.service;

import com.sportingtech.bets.api.dto.PlaceBetRequest;
import com.sportingtech.bets.domain.Selection;
import com.sportingtech.bets.infra.redis.OddsCache;
import com.sportingtech.bets.repository.SelectionRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;

import java.math.BigDecimal;
import java.util.List;

/**
 * Two-layer odds validation:
 *  1. Fast cache lookup (Redis) — accept if version + price match.
 *  2. On miss or mismatch, fall back to authoritative Postgres row.
 *
 * The DB row is authoritative; the cache is a latency optimisation.
 */
@Slf4j
@Service
@RequiredArgsConstructor
public class OddsValidator {

    private final OddsCache cache;
    private final SelectionRepository selections;

    public void validate(List<PlaceBetRequest.Leg> legs) {
        for (PlaceBetRequest.Leg leg : legs) {
            CurrentPrice current = currentFor(leg);
            if (current.suspended()) {
                throw new EventSuspendedException();
            }
            if (current.version() != leg.oddsVersion() || current.price().compareTo(leg.expectedOdds()) != 0) {
                throw new OddsChangedException(current.price());
            }
        }
    }

    private CurrentPrice currentFor(PlaceBetRequest.Leg leg) {
        return cache.get(leg.eventId(), leg.marketId(), leg.selectionId())
                .map(c -> new CurrentPrice(c.price(), c.version(), c.suspended()))
                .orElseGet(() -> {
                    Selection s = selections.findById(leg.selectionId())
                            .orElseThrow(() -> new SelectionNotFoundException(leg.selectionId()));
                    cache.put(leg.eventId(), leg.marketId(), leg.selectionId(),
                            new OddsCache.CachedPrice(s.getCurrentPrice(), s.getCurrentVersion(), s.getSuspended()));
                    return new CurrentPrice(s.getCurrentPrice(), s.getCurrentVersion(), s.getSuspended());
                });
    }

    private record CurrentPrice(BigDecimal price, long version, boolean suspended) {}
}
