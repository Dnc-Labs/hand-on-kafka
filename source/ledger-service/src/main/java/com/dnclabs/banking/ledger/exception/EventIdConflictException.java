package com.dnclabs.banking.ledger.exception;

public class EventIdConflictException extends RuntimeException {
    public EventIdConflictException(String message) {
        super(message);
    }
}
