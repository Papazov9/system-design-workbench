package com.sportingtech.bets.repository;

import com.sportingtech.bets.domain.Bet;
import org.springframework.data.jpa.repository.JpaRepository;

import java.util.Optional;
import java.util.UUID;

public interface BetRepository extends JpaRepository<Bet, Long> {

    Optional<Bet> findByPublicId(UUID publicId);

    Optional<Bet> findByUserIdAndIdempotencyKey(Long userId, String idempotencyKey);
}
