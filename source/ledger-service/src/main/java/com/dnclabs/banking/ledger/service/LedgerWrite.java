package com.dnclabs.banking.ledger.service;

import com.dnclabs.banking.events.MoneyDebited;
import com.dnclabs.banking.ledger.exception.InvalidLedgerEntryException;
import com.dnclabs.banking.ledger.exception.LedgerUnavailableException;
import org.springframework.jdbc.core.namedparam.NamedParameterJdbcTemplate;
import org.springframework.stereotype.Service;
import java.math.BigDecimal;
import java.time.ZoneOffset;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;

@Service
public class LedgerWrite {
    private final NamedParameterJdbcTemplate template;
    private final ConcurrentHashMap<String, AtomicInteger> attemptCounter = new ConcurrentHashMap<>();

    public LedgerWrite(NamedParameterJdbcTemplate template) {
        this.template = template;
    }

    public void write(MoneyDebited event, Integer partition, long offset) {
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

        String sql =  "INSERT INTO ledger_entry (event_id, transfer_id, account_id, entry_type, amount, currency, balance_after, occurred_at, kafka_partition, kafka_offset) " +
                "VALUES (:event_id, :transfer_id, :account_id, :entry_type, :amount, :currency, :balance_after, :occurred_at, :kafka_partition, :kafka_offset)";

        Map<String, Object> args = new HashMap<>();
        args.put("event_id", event.getEventId());
        args.put("transfer_id", key);
        args.put("account_id", event.getAccountId());
        args.put("entry_type", "DEBIT");
        args.put("amount", event.getAmount());
        args.put("currency", event.getCurrency());
        args.put("balance_after", event.getBalanceAfter());
        args.put("occurred_at", event.getOccurredAt().atOffset(ZoneOffset.UTC));
        args.put("kafka_partition", partition);
        args.put("kafka_offset", offset);
        template.update(sql,args);

        // Mô phỏng "DB đã commit nhưng offset chưa commit" (vd. app chết ngay sau khi ghi DB):
        // INSERT ở trên đã auto-commit (không có @Transactional) -> ném lỗi ở lần thử 1
        // -> offset không được commit -> error handler giao lại record -> lần 2 INSERT tiếp rồi thành công.
        // Kết quả: 2 dòng cùng event_id, cùng partition/offset, KHÔNG vào DLT (trùng im lặng).
        if(key.startsWith("CRASHAFTER")) {
            int attempt = attemptCounter.computeIfAbsent(key, k -> new AtomicInteger(0)).incrementAndGet();
            if(attempt == 1) {
                throw new LedgerUnavailableException(
                        "Crash SAU khi đã ghi DB (transferId=" + key + ", eventId=" + event.getEventId()
                                + ", lần thử " + attempt + ")");
            }
        }
    }
}
