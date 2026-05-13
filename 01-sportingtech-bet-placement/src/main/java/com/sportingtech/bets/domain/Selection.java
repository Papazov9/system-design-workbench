package com.sportingtech.bets.domain;

import jakarta.persistence.*;
import lombok.*;

import java.math.BigDecimal;

@Entity
@Table(name = "selection")
@Getter
@Setter
@NoArgsConstructor
@AllArgsConstructor
@Builder
public class Selection {

    @Id
    private Long id;

    @Column(name = "event_id", nullable = false)
    private Long eventId;

    @Column(name = "market_id", nullable = false)
    private Long marketId;

    @Column(name = "label", nullable = false, length = 64)
    private String label;

    @Column(name = "current_price", nullable = false, precision = 18, scale = 6)
    private BigDecimal currentPrice;

    @Column(name = "current_version", nullable = false)
    private Long currentVersion;

    @Column(name = "suspended", nullable = false)
    private Boolean suspended;
}
