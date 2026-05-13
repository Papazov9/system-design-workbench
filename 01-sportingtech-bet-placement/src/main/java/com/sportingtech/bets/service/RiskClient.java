package com.sportingtech.bets.service;

import com.sportingtech.bets.api.dto.PlaceBetRequest;
import io.github.resilience4j.circuitbreaker.annotation.CircuitBreaker;
import io.github.resilience4j.retry.annotation.Retry;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;
import org.springframework.web.client.ResourceAccessException;
import org.springframework.web.client.RestClient;

import java.math.BigDecimal;
import java.util.UUID;

/**
 * Risk service client. Pre-trade decision in <100 ms.
 *
 * <p>For this self-contained sample we don't run a separate risk service —
 * if {@code RISK_URL} isn't reachable, the fallback returns a deterministic
 * decision so the placement happy-path still works in dev. In production
 * the fallback would refuse high-risk bets.
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class RiskClient {

    public enum Decision { ALLOW, LIMIT, DENY }

    public record Request(Long userId, BigDecimal stake, String currency, int legCount) {}
    public record Response(Decision decision, String reason) {}

    private final RestClient.Builder restBuilder;

    @Value("${bets.risk.base-url}")
    private String baseUrl;

    @Value("${bets.risk.timeout-ms:100}")
    private int timeoutMs;

    private RestClient client() {
        return restBuilder.baseUrl(baseUrl).build();
    }

    @CircuitBreaker(name = "risk", fallbackMethod = "fallback")
    @Retry(name = "risk")
    public Decision evaluate(Long userId, PlaceBetRequest req) {
        var body = new Request(userId, req.stake().amount(), req.stake().currency(), req.legs().size());
        var resp = client().post()
                .uri("/v1/risk/evaluate")
                .header("X-Trace-Id", UUID.randomUUID().toString())
                .body(body)
                .retrieve()
                .body(Response.class);
        return resp == null ? Decision.ALLOW : resp.decision();
    }

    @SuppressWarnings("unused")
    private Decision fallback(Long userId, PlaceBetRequest req, Throwable t) {
        log.warn("risk service unavailable ({}); applying fallback policy", t.getClass().getSimpleName());
        // Conservative fallback: allow stakes under 50, deny above.
        // Document this in the SLO/runbook — never silently degrade money decisions.
        return req.stake().amount().compareTo(BigDecimal.valueOf(50)) <= 0
                ? Decision.ALLOW
                : Decision.DENY;
    }
}
