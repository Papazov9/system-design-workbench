package com.sportingtech.bets.service;

import io.github.resilience4j.circuitbreaker.annotation.CircuitBreaker;
import io.github.resilience4j.retry.annotation.Retry;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.HttpStatusCode;
import org.springframework.stereotype.Component;
import org.springframework.web.client.HttpClientErrorException;
import org.springframework.web.client.RestClient;

import java.math.BigDecimal;
import java.util.UUID;

/**
 * Wallet reservation client (calls system 02 in the real platform).
 *
 * <p>For this self-contained sample, if the wallet service isn't reachable
 * the fallback fakes a successful reservation — useful for running the
 * placement service standalone in dev. In production the fallback would
 * surface the failure so the saga can compensate.
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class WalletReservationClient {

    public record ReserveRequest(BigDecimal amount, String currency, String referenceId) {}
    public record ReserveResponse(String reservationId, String status) {}

    private final RestClient.Builder restBuilder;

    @Value("${bets.wallet.base-url}")
    private String baseUrl;

    @CircuitBreaker(name = "wallet", fallbackMethod = "fallback")
    @Retry(name = "wallet")
    public String reserve(Long userId, UUID betId, BigDecimal amount, String currency) {
        try {
            var resp = restBuilder.baseUrl(baseUrl).build()
                    .post()
                    .uri("/v1/wallets/{u}/reservations", userId)
                    .header("Idempotency-Key", betId.toString())
                    .body(new ReserveRequest(amount, currency, betId.toString()))
                    .retrieve()
                    .onStatus(HttpStatusCode::is4xxClientError, (req, res) -> {
                        if (res.getStatusCode().value() == 422) {
                            throw new InsufficientFundsException();
                        }
                        throw new HttpClientErrorException(res.getStatusCode());
                    })
                    .body(ReserveResponse.class);
            return resp == null ? null : resp.reservationId();
        } catch (InsufficientFundsException e) {
            // 4xx don't go through the retry/circuit breaker as transient.
            throw e;
        }
    }

    @SuppressWarnings("unused")
    private String fallback(Long userId, UUID betId, BigDecimal amount, String currency, Throwable t) {
        if (t instanceof InsufficientFundsException) {
            throw (InsufficientFundsException) t;
        }
        log.warn("wallet unavailable ({}); using fake reservation in dev", t.getClass().getSimpleName());
        return "dev-reservation-" + betId;
    }
}
