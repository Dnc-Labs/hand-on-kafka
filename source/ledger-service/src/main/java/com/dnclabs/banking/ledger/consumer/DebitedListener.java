package com.dnclabs.banking.ledger.consumer;
import com.dnclabs.banking.events.Constants;
import com.dnclabs.banking.events.MoneyDebited;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.stereotype.Component;

@Slf4j
@Component

public class DebitedListener {

    @KafkaListener(topics = Constants.MONEY_DEBITED_TOPIC, groupId = "ledger-service")
    public void consume(@Payload MoneyDebited message,
                        @Header(KafkaHeaders.RECEIVED_PARTITION) Integer partition,
                        @Header(KafkaHeaders.OFFSET) long offset
                        ) {
        log.info("Consume event id : {}, key : {} , partition : {}, offset : {}", message.getEventId(), message.getAccountId(), partition, offset);
    }

}
