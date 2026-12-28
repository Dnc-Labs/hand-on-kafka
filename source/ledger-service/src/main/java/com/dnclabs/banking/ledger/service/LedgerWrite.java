package com.dnclabs.banking.ledger.service;

import com.dnclabs.banking.events.MoneyDebited;
import com.dnclabs.banking.ledger.exception.EventIdConflictException;
import com.dnclabs.banking.ledger.exception.InvalidLedgerEntryException;
import com.dnclabs.banking.ledger.exception.LedgerUnavailableException;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.stereotype.Service;
import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;

@Service
public class LedgerWrite {
    private final ConcurrentHashMap<String, AtomicInteger> attemptCounter = new ConcurrentHashMap<>();
    private final LedgerEntryStore ledgerEntryStore;

    public LedgerWrite(LedgerEntryStore ledgerEntryStore) {
        this.ledgerEntryStore = ledgerEntryStore;
    }

    public WriteResult write(MoneyDebited event, Integer partition, long offset) {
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

        // save() chạy trong transaction riêng. Bị trùng thì transaction đó ĐÃ rollback xong,
        // nên đọc dòng cũ ở catch là một transaction mới, không bị PostgreSQL từ chối.
        try {
            this.ledgerEntryStore.save(event, partition, offset);
        } catch (DuplicateKeyException e) {
            requireSameContent(this.ledgerEntryStore.getDebitedByEventId(event.getEventId()), event);
            return WriteResult.DUPLICATE;
        }

        // Mô phỏng "DB đã commit nhưng offset chưa commit" (vd. app chết ngay sau khi ghi DB):
        // tới đây save() đã commit -> ném lỗi ở lần thử 1 -> offset không được commit
        // -> error handler giao lại record -> lần 2 bị UNIQUE(event_id) chặn -> DUPLICATE.
        // Kết quả: đúng 1 dòng, không vào DLT.
        if(key.startsWith("CRASHAFTER")) {
            int attempt = attemptCounter.computeIfAbsent(key, k -> new AtomicInteger(0)).incrementAndGet();
            if(attempt == 1) {
                throw new LedgerUnavailableException(
                        "Crash SAU khi đã ghi DB (transferId=" + key + ", eventId=" + event.getEventId()
                                + ", lần thử " + attempt + ")");
            }
        }
        return WriteResult.WRITTEN;
    }

    /**
     * Cùng eventId mà khác nội dung là lỗi phía gửi, không phải bản trùng: nuốt đi là mất giao dịch.
     * Không so occurredAt: hook gửi lại ở account-service gọi Instant.now() cho mỗi POST.
     */
    private static void requireSameContent(MoneyDebited existing, MoneyDebited incoming) {
        List<String> diffs = new ArrayList<>();
        if(!existing.getTransferId().equals(incoming.getTransferId())) {
            diffs.add(diff("transferId", existing.getTransferId(), incoming.getTransferId()));
        }
        if(!existing.getAccountId().equals(incoming.getAccountId())) {
            diffs.add(diff("accountId", existing.getAccountId(), incoming.getAccountId()));
        }
        // compareTo: 100.0 và 100.00 là cùng số tiền, equals() thì coi là khác
        if(existing.getAmount().compareTo(incoming.getAmount()) != 0) {
            diffs.add(diff("amount", existing.getAmount(), incoming.getAmount()));
        }
        if(!existing.getCurrency().equals(incoming.getCurrency())) {
            diffs.add(diff("currency", existing.getCurrency(), incoming.getCurrency()));
        }
        if(!diffs.isEmpty()) {
            throw new EventIdConflictException(
                    "eventId=" + incoming.getEventId() + " đã ghi sổ với nội dung khác: " + String.join("; ", diffs));
        }
    }

    private static String diff(String field, Object existing, Object incoming) {
        return field + " existing=" + existing + ", incoming=" + incoming;
    }
}
