package com.dnclabs.banking.ledger.consumer;
import com.dnclabs.banking.events.Constants;
import com.dnclabs.banking.events.MoneyDebited;
import com.dnclabs.banking.ledger.service.LedgerWrite;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.stereotype.Component;

@Slf4j
@Component

public class DebitedListener {
    private final LedgerWrite ledgerWrite;

    public DebitedListener(LedgerWrite ledgerWrite) {
        this.ledgerWrite = ledgerWrite;
    }

    @KafkaListener(topics = Constants.MONEY_DEBITED_TOPIC, groupId = "ledger-service")
    public void consume(@Payload MoneyDebited message,
                        @Header(KafkaHeaders.RECEIVED_PARTITION) Integer partition,
                        @Header(KafkaHeaders.OFFSET) long offset
                        ) {
        this.ledgerWrite.write(message, partition, offset);
        // Log SAU khi write() thành công -> dòng này nghĩa là "đã ghi sổ", không phải "đã nhận record"
        log.info("Ledger written - accountId={}, eventId={}, transferId={}, amount={}, partition={}, offset={}",
                message.getAccountId(),
                message.getEventId(),
                message.getTransferId(),
                message.getAmount(),
                partition,
                offset);
    }

}
