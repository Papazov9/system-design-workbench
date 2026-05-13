package com.sportingtech.bets.service;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.sportingtech.bets.api.dto.PlaceBetResponse;
import com.sportingtech.bets.domain.IdempotencyRecord;
import com.sportingtech.bets.repository.IdempotencyRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Clock;
import java.util.HexFormat;
import java.util.Optional;
import java.util.function.Supplier;

/**
 * Idempotency wrapper (foundations §1).
 *
 * <p>Behaviour:
 * <ul>
 *   <li>First call with a key + body hash → executes work, stores response, returns it.</li>
 *   <li>Repeat call with same key + same hash → returns cached response (no re-execution).</li>
 *   <li>Repeat call with same key + different hash → 422 idempotency_conflict.</li>
 *   <li>Repeat call while first is still in flight → 409 idempotency_in_progress.</li>
 * </ul>
 *
 * <p>The idempotency row is inserted in its OWN transaction so that work failures
 * don't roll it back — that lets us return a deterministic response on retry.
 */
@Slf4j
@Service
@RequiredArgsConstructor
public class IdempotencyService {

    private final IdempotencyRepository repo;
    private final ObjectMapper mapper;
    private final Clock clock;

    public ResponseEntity<PlaceBetResponse> execute(String key, Long userId,
                                                     Object requestBody,
                                                     Supplier<PlaceBetResponse> work) {
        String hash = sha256(canonical(requestBody));

        // Phase 1: try to claim the key. New tx so a duplicate-key conflict is contained.
        Optional<IdempotencyRecord> existing = tryInsert(key, userId, hash);
        if (existing.isPresent()) {
            return handleExisting(existing.get(), hash);
        }

        // Phase 2: execute work in caller's tx (the @Transactional on BetPlacementService).
        try {
            PlaceBetResponse response = work.get();
            String body = serialize(response);
            repo.markCompleted(key, body, 201, clock.instant());
            return ResponseEntity.status(HttpStatus.CREATED).body(response);
        } catch (RuntimeException ex) {
            // Mark idem failure path — leave row IN_PROGRESS so a retry can execute again.
            // (We still delete it so that a retry isn't blocked indefinitely.)
            repo.deleteById(key);
            throw ex;
        }
    }

    @Transactional(propagation = Propagation.REQUIRES_NEW)
    Optional<IdempotencyRecord> tryInsert(String key, Long userId, String hash) {
        try {
            repo.saveAndFlush(IdempotencyRecord.builder()
                    .key(key)
                    .userId(userId)
                    .requestHash(hash)
                    .status(IdempotencyRecord.Status.IN_PROGRESS)
                    .createdAt(clock.instant())
                    .build());
            return Optional.empty();
        } catch (DataIntegrityViolationException e) {
            return repo.findById(key);
        }
    }

    private ResponseEntity<PlaceBetResponse> handleExisting(IdempotencyRecord r, String hash) {
        if (!r.getRequestHash().equals(hash)) {
            throw new IdempotencyConflictException();
        }
        if (r.getStatus() == IdempotencyRecord.Status.IN_PROGRESS) {
            throw new IdempotencyInProgressException();
        }
        try {
            PlaceBetResponse cached = mapper.readValue(r.getResponseBody(), PlaceBetResponse.class);
            return ResponseEntity.status(r.getResponseCode()).body(cached);
        } catch (JsonProcessingException e) {
            throw new IllegalStateException("corrupt idempotency cache for key " + r.getKey(), e);
        }
    }

    private String canonical(Object body) {
        try {
            ObjectMapper m = mapper.copy().configure(SerializationFeature.ORDER_MAP_ENTRIES_BY_KEYS, true);
            return m.writeValueAsString(body);
        } catch (JsonProcessingException e) {
            throw new IllegalStateException(e);
        }
    }

    private String serialize(Object body) {
        try {
            return mapper.writeValueAsString(body);
        } catch (JsonProcessingException e) {
            throw new IllegalStateException(e);
        }
    }

    private static String sha256(String s) {
        try {
            return HexFormat.of().formatHex(
                    MessageDigest.getInstance("SHA-256").digest(s.getBytes(StandardCharsets.UTF_8)));
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }
}
