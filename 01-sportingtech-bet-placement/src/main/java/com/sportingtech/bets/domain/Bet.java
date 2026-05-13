package com.sportingtech.bets.domain;

import jakarta.persistence.*;
import lombok.*;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

@Entity
@Table(name = "bet",
       uniqueConstraints = @UniqueConstraint(name = "uk_bet_user_idem",
                                             columnNames = {"user_id", "idempotency_key"}))
@Getter
@Setter
@NoArgsConstructor
@AllArgsConstructor
@Builder
public class Bet {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    @Column(name = "public_id", nullable = false, unique = true)
    private UUID publicId;

    @Column(name = "user_id", nullable = false)
    private Long userId;

    @Enumerated(EnumType.STRING)
    @Column(name = "bet_type", nullable = false, length = 16)
    private BetType betType;

    @Column(name = "stake_amount", nullable = false, precision = 18, scale = 4)
    private BigDecimal stakeAmount;

    @Column(name = "stake_currency", nullable = false, length = 3)
    private String stakeCurrency;

    @Column(name = "total_odds", nullable = false, precision = 18, scale = 6)
    private BigDecimal totalOdds;

    @Column(name = "potential_payout", nullable = false, precision = 18, scale = 4)
    private BigDecimal potentialPayout;

    @Enumerated(EnumType.STRING)
    @Column(name = "status", nullable = false, length = 16)
    private BetStatus status;

    @Column(name = "placed_at", nullable = false)
    private Instant placedAt;

    @Column(name = "settled_at")
    private Instant settledAt;

    @Column(name = "idempotency_key", nullable = false, length = 64)
    private String idempotencyKey;

    @Version
    @Column(name = "version", nullable = false)
    private Integer version;

    @OneToMany(mappedBy = "bet", cascade = CascadeType.ALL, orphanRemoval = true, fetch = FetchType.LAZY)
    @Builder.Default
    private List<BetLeg> legs = new ArrayList<>();

    public void addLeg(BetLeg leg) {
        leg.setBet(this);
        legs.add(leg);
    }
}
