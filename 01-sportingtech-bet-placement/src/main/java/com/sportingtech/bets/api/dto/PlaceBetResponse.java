package com.sportingtech.bets.api.dto;

import com.sportingtech.bets.domain.Bet;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

public record PlaceBetResponse(
        UUID betId,
        String status,
        BigDecimal totalOdds,
        BigDecimal potentialPayout,
        Instant placedAt
) {

    public static PlaceBetResponse from(Bet bet) {
        return new PlaceBetResponse(
                bet.getPublicId(),
                bet.getStatus().name(),
                bet.getTotalOdds(),
                bet.getPotentialPayout(),
                bet.getPlacedAt()
        );
    }
}
