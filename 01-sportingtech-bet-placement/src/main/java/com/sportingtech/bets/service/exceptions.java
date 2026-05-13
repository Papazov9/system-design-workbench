package com.sportingtech.bets.service;

import lombok.Getter;

import java.math.BigDecimal;

/**
 * Domain exceptions. One file for brevity — split per class in a real codebase.
 * Mapped to HTTP responses by {@link com.sportingtech.bets.api.ErrorResponseAdvice}.
 */
public final class exceptions {
    private exceptions() {}
}

class IdempotencyConflictException extends RuntimeException {
    public IdempotencyConflictException() { super("idempotency_conflict"); }
}

class IdempotencyInProgressException extends RuntimeException {
    public IdempotencyInProgressException() { super("idempotency_in_progress"); }
}

@Getter
class OddsChangedException extends RuntimeException {
    private final BigDecimal currentOdds;
    public OddsChangedException(BigDecimal currentOdds) {
        super("odds_changed");
        this.currentOdds = currentOdds;
    }
}

class EventSuspendedException extends RuntimeException {
    public EventSuspendedException() { super("event_suspended"); }
}

class SelectionNotFoundException extends RuntimeException {
    public SelectionNotFoundException(Long id) { super("selection_not_found: " + id); }
}

class RiskRejectedException extends RuntimeException {
    public RiskRejectedException(String reason) { super(reason); }
}

class WalletUnavailableException extends RuntimeException {
    public WalletUnavailableException(Throwable t) { super("wallet_unavailable", t); }
}

class InsufficientFundsException extends RuntimeException {
    public InsufficientFundsException() { super("insufficient_funds"); }
}
