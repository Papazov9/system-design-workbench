package com.sportingtech.bets.api;

import com.sportingtech.bets.api.dto.ErrorResponse;
import com.sportingtech.bets.service.*;
import jakarta.validation.ConstraintViolationException;
import lombok.extern.slf4j.Slf4j;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.MethodArgumentNotValidException;
import org.springframework.web.bind.MissingRequestHeaderException;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;

import java.util.Map;

@Slf4j
@RestControllerAdvice
public class ErrorResponseAdvice {

    @ExceptionHandler(IdempotencyConflictException.class)
    public ResponseEntity<ErrorResponse> conflict(IdempotencyConflictException e) {
        return ResponseEntity.status(HttpStatus.UNPROCESSABLE_ENTITY)
                .body(ErrorResponse.of("idempotency_conflict", "same key with different body"));
    }

    @ExceptionHandler(IdempotencyInProgressException.class)
    public ResponseEntity<ErrorResponse> inProgress(IdempotencyInProgressException e) {
        return ResponseEntity.status(HttpStatus.CONFLICT)
                .body(ErrorResponse.of("idempotency_in_progress", "retry shortly"));
    }

    @ExceptionHandler(OddsChangedException.class)
    public ResponseEntity<ErrorResponse> oddsChanged(OddsChangedException e) {
        return ResponseEntity.status(HttpStatus.CONFLICT)
                .body(ErrorResponse.of("odds_changed", "price moved",
                        Map.of("currentOdds", e.getCurrentOdds())));
    }

    @ExceptionHandler(EventSuspendedException.class)
    public ResponseEntity<ErrorResponse> suspended(EventSuspendedException e) {
        return ResponseEntity.status(HttpStatus.CONFLICT)
                .body(ErrorResponse.of("event_suspended", "market suspended"));
    }

    @ExceptionHandler(SelectionNotFoundException.class)
    public ResponseEntity<ErrorResponse> selectionNotFound(SelectionNotFoundException e) {
        return ResponseEntity.status(HttpStatus.NOT_FOUND)
                .body(ErrorResponse.of("selection_not_found", e.getMessage()));
    }

    @ExceptionHandler(RiskRejectedException.class)
    public ResponseEntity<ErrorResponse> risk(RiskRejectedException e) {
        return ResponseEntity.status(HttpStatus.FORBIDDEN)
                .body(ErrorResponse.of(e.getMessage(), "risk service blocked the bet"));
    }

    @ExceptionHandler(InsufficientFundsException.class)
    public ResponseEntity<ErrorResponse> noFunds(InsufficientFundsException e) {
        return ResponseEntity.status(HttpStatus.UNPROCESSABLE_ENTITY)
                .body(ErrorResponse.of("insufficient_funds", "wallet rejected reservation"));
    }

    @ExceptionHandler(WalletUnavailableException.class)
    public ResponseEntity<ErrorResponse> walletDown(WalletUnavailableException e) {
        return ResponseEntity.status(HttpStatus.SERVICE_UNAVAILABLE)
                .body(ErrorResponse.of("wallet_unavailable", "downstream wallet failure"));
    }

    @ExceptionHandler({MethodArgumentNotValidException.class, ConstraintViolationException.class})
    public ResponseEntity<ErrorResponse> validation(Exception e) {
        return ResponseEntity.status(HttpStatus.BAD_REQUEST)
                .body(ErrorResponse.of("validation_error", e.getMessage()));
    }

    @ExceptionHandler(MissingRequestHeaderException.class)
    public ResponseEntity<ErrorResponse> missingHeader(MissingRequestHeaderException e) {
        return ResponseEntity.status(HttpStatus.BAD_REQUEST)
                .body(ErrorResponse.of("missing_header", e.getHeaderName() + " is required"));
    }

    @ExceptionHandler(Exception.class)
    public ResponseEntity<ErrorResponse> generic(Exception e) {
        log.error("unhandled exception", e);
        return ResponseEntity.status(HttpStatus.INTERNAL_SERVER_ERROR)
                .body(ErrorResponse.of("internal_error", "see server logs"));
    }
}
