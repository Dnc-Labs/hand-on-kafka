package com.dnclabs.banking.ledger.service;

import com.dnclabs.banking.events.MoneyDebited;
import com.dnclabs.banking.ledger.exception.InvalidLedgerEntryException;
import com.dnclabs.banking.ledger.exception.LedgerUnavailableException;
import org.springframework.stereotype.Service;
import java.math.BigDecimal;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;

@Service
public class LedgerWrite {
    private final ConcurrentHashMap<String, AtomicInteger> attemptCounter = new ConcurrentHashMap<>();

    public void write(MoneyDebited event) {
        String key = event.getTransferId();
        // Message của exception CHÍNH LÀ dòng log ở recoverer/DLT -> nhét đủ dữ kiện để chẩn đoán,
        // đừng để "Amount must be greater than 0" chung chung (sai bao nhiêu? của ai?)
        if(event.getAmount().compareTo(BigDecimal.ZERO) <= 0) {
            throw new InvalidLedgerEntryException(
                    "Amount must be > 0 but was " + event.getAmount() + " (transferId=" + key + ")");
        }
        if(key.startsWith("FLAKY") ) {
            int transferIdEvent = attemptCounter.computeIfAbsent(key, k -> new AtomicInteger(0)).incrementAndGet();
            if(transferIdEvent < 3) {
                throw new LedgerUnavailableException(
                        "Ledger backend tạm thời lỗi (transferId=" + key + ", lần thử " + transferIdEvent + "/3)");
            }
        }
        if(key.startsWith("DOWN")) {
            throw new LedgerUnavailableException("Ledger backend DOWN (transferId=" + key + ")");
        }
    }
}
