package com.dnclabs.banking.ledger.service;

import com.dnclabs.banking.events.MoneyDebited;
import org.springframework.jdbc.core.BeanPropertyRowMapper;
import org.springframework.jdbc.core.namedparam.NamedParameterJdbcTemplate;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.annotation.Transactional;

import java.time.ZoneOffset;
import java.util.HashMap;
import java.util.Map;

@Repository
@Transactional(readOnly = true)
public class LedgerEntryStore {
    private final NamedParameterJdbcTemplate template;

    public LedgerEntryStore(NamedParameterJdbcTemplate template) {
        this.template = template;
    }

    @Transactional
    public void save(MoneyDebited event, Integer partition, long offset) {
            String sql =  "INSERT INTO ledger_entry (event_id, transfer_id, account_id, entry_type, amount, currency, balance_after, occurred_at, kafka_partition, kafka_offset) " +
                    "VALUES (:event_id, :transfer_id, :account_id, :entry_type, :amount, :currency, :balance_after, :occurred_at, :kafka_partition, :kafka_offset)";
            Map<String, Object> args = new HashMap<>();
            args.put("event_id", event.getEventId());
            args.put("transfer_id", event.getTransferId());
            args.put("account_id", event.getAccountId());
            args.put("entry_type", "DEBIT");
            args.put("amount", event.getAmount());
            args.put("currency", event.getCurrency());
            args.put("balance_after", event.getBalanceAfter());
            args.put("occurred_at", event.getOccurredAt().atOffset(ZoneOffset.UTC));
            args.put("kafka_partition", partition);
            args.put("kafka_offset", offset);
            template.update(sql,args);
    }

    public MoneyDebited getDebitedByEventId(String eventId) {
        return template.query(
                "SELECT * FROM ledger_entry WHERE event_id = :event_id",
                Map.of("event_id", eventId),
                new BeanPropertyRowMapper<>(MoneyDebited.class)).stream().findFirst()
                .orElseThrow(() -> new IllegalStateException("Không thấy dòng sổ của eventId=" + eventId));
    }
}
