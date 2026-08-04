package com.dnclabs.banking.ledger.exception;

public class InvalidLedgerEntryException extends IllegalArgumentException {

    public InvalidLedgerEntryException(String message) {
        super(message);
    }
}
