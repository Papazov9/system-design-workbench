package com.sportingtech.bets.api.dto;

import com.fasterxml.jackson.annotation.JsonCreator;
import jakarta.validation.Valid;
import jakarta.validation.constraints.*;

import java.math.BigDecimal;
import java.util.List;

public record PlaceBetRequest(
        @NotNull @Valid Stake stake,
        @NotNull @Size(min = 1, max = 20) @Valid List<Leg> legs,
        @NotNull AcceptOddsChange acceptOddsChange
) {

    public enum AcceptOddsChange { NONE, UP, ANY }

    public record Stake(
            @NotNull @DecimalMin(value = "0.01") BigDecimal amount,
            @NotBlank @Pattern(regexp = "[A-Z]{3}") String currency
    ) {}

    public record Leg(
            @NotNull @Positive Long eventId,
            @NotNull @Positive Long marketId,
            @NotNull @Positive Long selectionId,
            @NotNull @DecimalMin(value = "1.01") BigDecimal expectedOdds,
            @NotNull @Positive Long oddsVersion
    ) {

        @JsonCreator
        public Leg {}
    }
}
