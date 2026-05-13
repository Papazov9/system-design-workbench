package com.sportingtech.bets;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import com.sportingtech.bets.api.dto.PlaceBetRequest;
import com.sportingtech.bets.domain.Bet;
import com.sportingtech.bets.infra.outbox.OutboxEvent;
import com.sportingtech.bets.repository.BetRepository;
import com.sportingtech.bets.repository.OutboxRepository;
import com.sportingtech.bets.service.*;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.Spy;
import org.mockito.junit.jupiter.MockitoExtension;

import java.math.BigDecimal;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.*;

@ExtendWith(MockitoExtension.class)
class BetPlacementServiceTest {

    @Mock OddsValidator oddsValidator;
    @Mock RiskClient riskClient;
    @Mock WalletReservationClient walletClient;
    @Mock BetRepository bets;
    @Mock OutboxRepository outbox;
    @Spy  ObjectMapper mapper = new ObjectMapper().registerModule(new JavaTimeModule());

    Clock clock = Clock.fixed(Instant.parse("2025-05-13T19:51:00Z"), ZoneOffset.UTC);

    BetPlacementService svc;

    @BeforeEach
    void setUp() {
        svc = new BetPlacementService(oddsValidator, riskClient, walletClient,
                bets, outbox, mapper, clock);
    }

    @Test
    void rejectsWhenOddsChanged() {
        doThrow(new com.sportingtech.bets.service.OddsChangedException(BigDecimal.valueOf(2.05)))
                .when(oddsValidator).validate(any());

        assertThatThrownBy(() -> svc.place(99L, "k1", validRequest()))
                .isInstanceOf(com.sportingtech.bets.service.OddsChangedException.class);

        verifyNoInteractions(walletClient, bets, outbox);
    }

    @Test
    void rejectsWhenRiskDenies() {
        when(riskClient.evaluate(anyLong(), any())).thenReturn(RiskClient.Decision.DENY);

        assertThatThrownBy(() -> svc.place(99L, "k1", validRequest()))
                .isInstanceOf(com.sportingtech.bets.service.RiskRejectedException.class);

        verifyNoInteractions(walletClient, bets, outbox);
    }

    @Test
    void persistsBetAndAppendsOutboxOnHappyPath() {
        when(riskClient.evaluate(anyLong(), any())).thenReturn(RiskClient.Decision.ALLOW);
        when(walletClient.reserve(anyLong(), any(UUID.class), any(), any())).thenReturn("res-1");
        when(bets.save(any(Bet.class))).thenAnswer(inv -> {
            Bet b = inv.getArgument(0);
            b.setId(1L);
            return b;
        });
        when(bets.findById(any())).thenAnswer(inv -> java.util.Optional.of(new Bet()));

        var resp = svc.place(99L, "k1", validRequest());

        assertThat(resp.status()).isEqualTo("ACCEPTED");
        assertThat(resp.totalOdds()).isEqualByComparingTo("2.10");
        assertThat(resp.potentialPayout()).isEqualByComparingTo("21.00");

        ArgumentCaptor<OutboxEvent> outboxCap = ArgumentCaptor.forClass(OutboxEvent.class);
        verify(outbox).save(outboxCap.capture());
        OutboxEvent ev = outboxCap.getValue();
        assertThat(ev.getEventType()).isEqualTo("BET_PLACED");
        assertThat(ev.getAggregateType()).isEqualTo("BET");
        assertThat(ev.getPayload()).contains("\"BET_PLACED\"".substring(1, 11)); // contains BET_PLACED-ish marker
    }

    @Test
    void compensatesBetWhenWalletReportsInsufficientFunds() {
        when(riskClient.evaluate(anyLong(), any())).thenReturn(RiskClient.Decision.ALLOW);
        when(walletClient.reserve(anyLong(), any(UUID.class), any(), any()))
                .thenThrow(new com.sportingtech.bets.service.InsufficientFundsException());
        when(bets.save(any(Bet.class))).thenAnswer(inv -> {
            Bet b = inv.getArgument(0);
            b.setId(1L);
            return b;
        });
        when(bets.findById(any())).thenAnswer(inv -> java.util.Optional.of(savedBet()));

        assertThatThrownBy(() -> svc.place(99L, "k1", validRequest()))
                .isInstanceOf(com.sportingtech.bets.service.InsufficientFundsException.class);

        // both placement and void outbox events expected
        verify(outbox, times(2)).save(any(OutboxEvent.class));
    }

    private static PlaceBetRequest validRequest() {
        return new PlaceBetRequest(
                new PlaceBetRequest.Stake(BigDecimal.valueOf(10), "EUR"),
                List.of(new PlaceBetRequest.Leg(1001L, 1L, 10011L, BigDecimal.valueOf(2.10), 1L)),
                PlaceBetRequest.AcceptOddsChange.NONE);
    }

    private static Bet savedBet() {
        return Bet.builder()
                .id(1L)
                .publicId(UUID.randomUUID())
                .userId(99L)
                .stakeAmount(BigDecimal.TEN)
                .stakeCurrency("EUR")
                .totalOdds(BigDecimal.valueOf(2.10))
                .potentialPayout(BigDecimal.valueOf(21))
                .status(com.sportingtech.bets.domain.BetStatus.ACCEPTED)
                .placedAt(Instant.now())
                .idempotencyKey("k1")
                .build();
    }
}
