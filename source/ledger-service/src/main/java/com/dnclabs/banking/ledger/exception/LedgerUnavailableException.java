package com.dnclabs.banking.ledger.exception;

public class LedgerUnavailableException extends RuntimeException{
    public LedgerUnavailableException(String message) {
        super(message);
    }
}
