package com.dnclabs.banking.ledger.config;

import com.dnclabs.banking.events.MoneyDebited;
import com.dnclabs.banking.ledger.exception.InvalidLedgerEntryException;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.NestedExceptionUtils;
import org.springframework.kafka.core.KafkaOperations;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.ConsumerRecordRecoverer;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.util.backoff.FixedBackOff;
import java.util.LinkedHashMap;
import java.util.Map;

@Slf4j
@Configuration

public class KafkaErrorHandlerConfig {

    @Bean
    public DefaultErrorHandler kafkaErrorHandler(KafkaTemplate<String, Object> avroTemplate) {
        FixedBackOff fixedBackOff = new FixedBackOff(5000L, 3L);

        KafkaTemplate<String, Object> bytesTemplate = new KafkaTemplate<>(avroTemplate.getProducerFactory(), Map.of(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class));
        Map<Class<?>, KafkaOperations<?,?>> templates = new LinkedHashMap<>();

        templates.put(byte[].class, bytesTemplate);
        templates.put(MoneyDebited.class, avroTemplate );
        templates.put(Object.class, avroTemplate);

        ConsumerRecordRecoverer recoverer = (record, ex) -> {
            // value() có thể null (ErrorHandlingDeserializer trả null khi record hỏng)
            // -> instanceof lo cả ca null lẫn ca sai kiểu, không cần cast mù
            String eventId = "<NO_VALUE>";
            String transferId = "<NO_VALUE>";
            if (record.value() instanceof MoneyDebited event) {
                eventId = event.getEventId();
                transferId = event.getTransferId();
            }
            log.error("RECOVERED (hết retry, record bị bỏ qua) - topic={}, partition={}, offset={}, "
                            + "accountId={}, eventId={}, transferId={}, cause={}: {}",
                    record.topic(),
                    record.partition(),
                    record.offset(),
                    record.key(),
                    eventId,
                    transferId,
                    rootCauseOf(ex).getClass().getSimpleName(),
                    rootCauseOf(ex).getMessage());
        };

        DeadLetterPublishingRecoverer dlpr = new DeadLetterPublishingRecoverer(templates);

        DefaultErrorHandler errorHandler = new DefaultErrorHandler(dlpr, fixedBackOff);

        errorHandler.addNotRetryableExceptions(InvalidLedgerEntryException.class);

        errorHandler.setRetryListeners((record, ex, deliveryAttempt) ->
                log.warn("Delivery attempt #{} FAILED - partition={}, offset={}, cause={}: {}",
                        deliveryAttempt,
                        record.partition(),
                        record.offset(),
                        rootCauseOf(ex).getClass().getSimpleName(),
                        rootCauseOf(ex).getMessage()));
        return errorHandler;
    }

    /**
     * Exception từ @KafkaListener luôn bị bọc trong ListenerExecutionFailedException.
     * Log tên/message của cái vỏ đó là vô dụng ("Listener method '...' threw exception"),
     * và từ Spring 6 thì message của cause KHÔNG còn được nối vào nữa.
     * -> lột hết vỏ, lấy nguyên nhân gốc.
     */
    private static Throwable rootCauseOf(Exception ex) {
        return NestedExceptionUtils.getMostSpecificCause(ex);
    }
}
