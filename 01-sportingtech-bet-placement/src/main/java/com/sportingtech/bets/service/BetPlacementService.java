package com.sportingtech.bets.service;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.sportingtech.bets.api.dto.PlaceBetRequest;
import com.sportingtech.bets.api.dto.PlaceBetResponse;
import com.sportingtech.bets.domain.*;
import com.sportingtech.bets.infra.outbox.OutboxEvent;
import com.sportingtech.bets.repository.BetRepository;
import com.sportingtech.bets.repository.OutboxRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.time.Clock;
import java.util.Map;
import java.util.UUID;

/**
 * Core placement orchestrator.
 *
 * <p>Single DB transaction commits:
 *   1. {@code bet} + {@code bet_leg}s
 *   2. {@code outbox_event} for {@code BET_PLACED}
 *
 * <p>Wallet reservation is a remote call — kept OUTSIDE the @Transactional method
 * boundary so we never hold DB locks across HTTP. The reservation result
 * influences the response code but the bet is already durable on commit.
 */
@Slf4j
@Service
@RequiredArgsConstructor
public class BetPlacementService {

    private final OddsValidator oddsValidator;
    private final RiskClient riskClient;
    private final WalletReservationClient walletClient;
    private final BetRepository bets;
    private final OutboxRepository outbox;
    private final ObjectMapper mapper;
    private final Clock clock;

    public PlaceBetResponse place(Long userId, String idempotencyKey, PlaceBetRequest req) {
        // 1. Pre-trade validation — odds + event + risk. NOT inside the DB tx.
        oddsValidator.validate(req.legs());

        RiskClient.Decision risk = riskClient.evaluate(userId, req);
        if (risk == RiskClient.Decision.DENY) {
            throw new RiskRejectedException("risk_blocked");
        }

        // 2. Persist bet + outbox in one tx.
        Bet bet = persistBet(userId, idempotencyKey, req);

        // 3. Reserve wallet — remote call OUTSIDE the DB tx.
        try {
            String reservationId = walletClient.reserve(
                    userId, bet.getPublicId(), bet.getStakeAmount(), bet.getStakeCurrency());
            log.info("placed bet={} user={} reservation={}", bet.getPublicId(), userId, reservationId);
        } catch (InsufficientFundsException e) {
            // Compensate — the bet exists in DB, so we void it and emit a compensating event.
            voidBet(bet, "insufficient_funds");
            throw e;
        }

        return PlaceBetResponse.from(bet);
    }

    @Transactional
    Bet persistBet(Long userId, String idempotencyKey, PlaceBetRequest req) {
        BigDecimal totalOdds = req.legs().stream()
                .map(PlaceBetRequest.Leg::expectedOdds)
                .reduce(BigDecimal.ONE, BigDecimal::multiply)
                .setScale(6, RoundingMode.HALF_UP);

        BigDecimal payout = req.stake().amount().multiply(totalOdds).setScale(4, RoundingMode.HALF_UP);

        Bet bet = Bet.builder()
                .publicId(UUID.randomUUID())
                .userId(userId)
                .betType(req.legs().size() == 1 ? BetType.SINGLE : BetType.ACCA)
                .stakeAmount(req.stake().amount())
                .stakeCurrency(req.stake().currency())
                .totalOdds(totalOdds)
                .potentialPayout(payout)
                .status(BetStatus.ACCEPTED)
                .placedAt(clock.instant())
                .idempotencyKey(idempotencyKey)
                .build();

        for (PlaceBetRequest.Leg legReq : req.legs()) {
            bet.addLeg(BetLeg.builder()
                    .eventId(legReq.eventId())
                    .marketId(legReq.marketId())
                    .selectionId(legReq.selectionId())
                    .oddsPrice(legReq.expectedOdds())
                    .oddsVersion(legReq.oddsVersion())
                    .legStatus("PENDING")
                    .build());
        }

        Bet saved = bets.save(bet);
        outbox.save(buildOutboxEvent(saved, "BET_PLACED",
                Map.of(
                        "betId", saved.getPublicId(),
                        "userId", userId,
                        "stake", saved.getStakeAmount(),
                        "currency", saved.getStakeCurrency(),
                        "totalOdds", saved.getTotalOdds(),
                        "potentialPayout", saved.getPotentialPayout(),
                        "placedAt", saved.getPlacedAt().toString())));
        return saved;
    }

    @Transactional
    void voidBet(Bet bet, String reason) {
        Bet b = bets.findById(bet.getId()).orElseThrow();
        b.setStatus(BetStatus.VOIDED);
        outbox.save(buildOutboxEvent(b, "BET_VOIDED",
                Map.of("betId", b.getPublicId(), "reason", reason)));
    }

    private OutboxEvent buildOutboxEvent(Bet bet, String eventType, Map<String, Object> payload) {
        try {
            return OutboxEvent.builder()
                    .aggregateType("BET")
                    .aggregateId(bet.getPublicId().toString())
                    .eventType(eventType)
                    .payload(mapper.writeValueAsString(payload))
                    .createdAt(clock.instant())
                    .build();
        } catch (JsonProcessingException e) {
            throw new IllegalStateException("cannot serialise outbox payload", e);
        }
    }
}
