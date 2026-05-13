package com.sportingtech.bets.domain;

import jakarta.persistence.*;
import lombok.*;

import java.math.BigDecimal;

@Entity
@Table(name = "bet_leg")
@Getter
@Setter
@NoArgsConstructor
@AllArgsConstructor
@Builder
public class BetLeg {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    @ManyToOne(fetch = FetchType.LAZY)
    @JoinColumn(name = "bet_id", nullable = false)
    private Bet bet;

    @Column(name = "event_id", nullable = false)
    private Long eventId;

    @Column(name = "market_id", nullable = false)
    private Long marketId;

    @Column(name = "selection_id", nullable = false)
    private Long selectionId;

    @Column(name = "odds_price", nullable = false, precision = 18, scale = 6)
    private BigDecimal oddsPrice;

    @Column(name = "odds_version", nullable = false)
    private Long oddsVersion;

    @Column(name = "leg_status", nullable = false, length = 16)
    private String legStatus;

    @Column(name = "settled_result", length = 16)
    private String settledResult;
}
