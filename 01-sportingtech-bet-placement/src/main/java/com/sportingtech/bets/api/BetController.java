package com.sportingtech.bets.api;

import com.sportingtech.bets.api.dto.PlaceBetRequest;
import com.sportingtech.bets.api.dto.PlaceBetResponse;
import com.sportingtech.bets.domain.Bet;
import com.sportingtech.bets.repository.BetRepository;
import com.sportingtech.bets.service.BetPlacementService;
import com.sportingtech.bets.service.IdempotencyService;
import jakarta.validation.Valid;
import jakarta.validation.constraints.NotBlank;
import lombok.RequiredArgsConstructor;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.util.UUID;

@RestController
@RequestMapping("/v1/bets")
@RequiredArgsConstructor
public class BetController {

    private final IdempotencyService idem;
    private final BetPlacementService placement;
    private final BetRepository bets;

    /**
     * Place a bet. Mandatory {@code Idempotency-Key} header — replays return the
     * cached response. {@code X-User-Id} is a stand-in for JWT extraction.
     */
    @PostMapping
    public ResponseEntity<PlaceBetResponse> place(
            @RequestHeader("Idempotency-Key") @NotBlank String idemKey,
            @RequestHeader("X-User-Id") Long userId,
            @Valid @RequestBody PlaceBetRequest request) {

        return idem.execute(idemKey, userId, request,
                () -> placement.place(userId, idemKey, request));
    }

    @GetMapping("/{publicId}")
    public ResponseEntity<PlaceBetResponse> get(@PathVariable("publicId") UUID publicId) {
        return bets.findByPublicId(publicId)
                .map(PlaceBetResponse::from)
                .map(ResponseEntity::ok)
                .orElseGet(() -> ResponseEntity.status(HttpStatus.NOT_FOUND).build());
    }
}
