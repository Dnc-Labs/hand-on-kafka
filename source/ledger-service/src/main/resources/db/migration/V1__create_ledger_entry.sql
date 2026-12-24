

CREATE TABLE ledger_entry (
    id UUID DEFAULT gen_random_uuid() PRIMARY KEY,
    event_id VARCHAR(64) NOT NULL,
    transfer_id VARCHAR(100) NOT NULL,
    account_id VARCHAR(100) NOT NULL,
    entry_type VARCHAR(10) CHECK (entry_type IN ('DEBIT','CREDIT')) NOT NULL,
    amount NUMERIC(18,2) NOT NULL,
    currency VARCHAR(10) NOT NULL,
    balance_after NUMERIC(18,2) NOT NULL,
    occurred_at TIMESTAMPTZ NOT NULL,
    kafka_partition INT NOT NULL,
    kafka_offset BIGINT NOT NULL,
    created_at TIMESTAMPTZ DEFAULT CURRENT_TIMESTAMP NOT NULL
);
