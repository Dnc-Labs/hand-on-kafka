package com.dnclabs.banking.ledger.service;

import com.dnclabs.banking.events.MoneyDebited;
import com.dnclabs.banking.ledger.exception.EventIdConflictException;
import com.dnclabs.banking.ledger.exception.LedgerUnavailableException;
import org.junit.jupiter.api.Test;
import org.springframework.dao.DuplicateKeyException;
import java.math.BigDecimal;
import java.time.Instant;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.doNothing;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/** Không cần DB hay Kafka: LedgerEntryStore được mock. */
class LedgerWriteTest {
    private final LedgerEntryStore store = mock(LedgerEntryStore.class);
    private final LedgerWrite ledgerWrite = new LedgerWrite(store);

    @Test
    void newEvent_isWritten() {
        assertThat(ledgerWrite.write(event("T-1", "100.00"), 0, 1L)).isEqualTo(WriteResult.WRITTEN);
    }

    @Test
    void sameContent_isDuplicate_evenIfOccurredAtAndScaleDiffer() {
        MoneyDebited existing = event("T-1", "100.0");
        existing.setOccurredAt(Instant.EPOCH);
        alreadyStored(existing);

        assertThat(ledgerWrite.write(event("T-1", "100.00"), 0, 2L)).isEqualTo(WriteResult.DUPLICATE);
    }

    @Test
    void differentContent_isConflict() {
        alreadyStored(event("T-1", "100.00"));

        assertThatThrownBy(() -> ledgerWrite.write(event("T-1", "999.00"), 0, 2L))
                .isInstanceOf(EventIdConflictException.class)
                .hasMessageContaining("amount existing=100.00, incoming=999.00");
        assertThatThrownBy(() -> ledgerWrite.write(event("T-2", "100.00"), 0, 3L))
                .isInstanceOf(EventIdConflictException.class)
                .hasMessageContaining("transferId existing=T-1, incoming=T-2");
    }

    @Test
    void crashAfterCommit_thenRedelivered_isDuplicate() {
        MoneyDebited event = event("CRASHAFTER-T", "100.00");
        doNothing().doThrow(new DuplicateKeyException("uq")).when(store).save(any(), anyInt(), anyLong());
        when(store.getDebitedByEventId("E-1")).thenReturn(event);

        assertThatThrownBy(() -> ledgerWrite.write(event, 0, 1L)).isInstanceOf(LedgerUnavailableException.class);
        assertThat(ledgerWrite.write(event, 0, 1L)).isEqualTo(WriteResult.DUPLICATE);
    }

    private void alreadyStored(MoneyDebited existing) {
        doThrow(new DuplicateKeyException("uq")).when(store).save(any(), anyInt(), anyLong());
        when(store.getDebitedByEventId("E-1")).thenReturn(existing);
    }

    private static MoneyDebited event(String transferId, String amount) {
        MoneyDebited event = new MoneyDebited();
        event.setEventId("E-1");
        event.setTransferId(transferId);
        event.setAccountId("ACC-1");
        event.setAmount(new BigDecimal(amount));
        event.setCurrency("VND");
        event.setBalanceAfter(new BigDecimal("900.00"));
        event.setOccurredAt(Instant.now());
        return event;
    }
}
