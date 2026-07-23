package com.dnclabs.banking.account.service;

import com.dnclabs.banking.account.dto.DebitedResponse;
import com.dnclabs.banking.events.MoneyDebited;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Service;

import java.util.concurrent.ExecutionException;

@Service
public class AccountEventPublisher {
    private static final Logger log = LoggerFactory.getLogger(AccountEventPublisher.class);
    private final KafkaTemplate<String, MoneyDebited> kafkaTemplate;
    private final String MONEY_DEBITED_TOPIC = "banking.account.debited";

    public AccountEventPublisher(KafkaTemplate<String, MoneyDebited> kafkaTemplate) {
        this.kafkaTemplate = kafkaTemplate;
    }

    public DebitedResponse publishDebited(MoneyDebited event) throws ExecutionException, InterruptedException {
         SendResult<String, MoneyDebited> result =  kafkaTemplate.send(MONEY_DEBITED_TOPIC, event.getAccountId(), event).get();
         RecordMetadata recordData = result.getRecordMetadata();
         log.info("Event id : {}, key : {} , partition : {}, offset : {}", event.getEventId(), event.getAccountId(), recordData.partition(), recordData.offset());
         return DebitedResponse.builder(recordData.partition(), recordData.offset());
    }
}
