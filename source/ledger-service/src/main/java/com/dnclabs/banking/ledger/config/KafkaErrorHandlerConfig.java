package com.dnclabs.banking.ledger.config;

import com.dnclabs.banking.events.MoneyDebited;
import com.dnclabs.banking.ledger.exception.EventIdConflictException;
import com.dnclabs.banking.ledger.exception.InvalidLedgerEntryException;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.NestedExceptionUtils;
import org.springframework.kafka.core.KafkaOperations;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.ConsumerAwareRecordRecoverer;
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
        templates.put(MoneyDebited.class, avroTemplate);
        templates.put(Object.class, avroTemplate);

        DeadLetterPublishingRecoverer dlpr = new DeadLetterPublishingRecoverer(templates);

        ConsumerAwareRecordRecoverer recoverer = (record, consumer, ex) -> {
            // value() null khi poison pill (ErrorHandlingDeserializer) -> instanceof lo cả ca null
            String eventId = "<NO_VALUE>";
            String transferId = "<NO_VALUE>";
            if (record.value() instanceof MoneyDebited event) {
                eventId = event.getEventId();
                transferId = event.getTransferId();
            }
            Throwable cause = rootCauseOf(ex);
            String context = String.format(
                    "topic=%s, partition=%d, offset=%d, accountId=%s, eventId=%s, transferId=%s, cause=%s: %s",
                    record.topic(), record.partition(), record.offset(), record.key(),
                    eventId, transferId, cause.getClass().getSimpleName(), cause.getMessage());

            try {
                // accept() chỉ trả về khi verifySendResult đã xác nhận record nằm trong DLT
                dlpr.accept(record, consumer, ex);
            }
            catch (RuntimeException publishEx) {
                // KHÔNG nuốt: ném tiếp -> không commit offset -> seek lại -> partition bị chặn tới khi DLT gửi được
                log.error("[DLT-PUBLISH-FAILED] gửi DLT thất bại, partition bị chặn, sẽ thử lại - {}", context, publishEx);
                throw publishEx;
            }
            // Dòng để alert: chỉ in khi record ĐÃ an toàn trong DLT (offset gốc sẽ được commit ngay sau đó)
            log.error("[DLT] hết retry, record đã chuyển sang DLT - {}", context);
        };

        DefaultErrorHandler errorHandler = new DefaultErrorHandler(recoverer, fixedBackOff);

        errorHandler.addNotRetryableExceptions(InvalidLedgerEntryException.class);
        errorHandler.addNotRetryableExceptions(EventIdConflictException.class);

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
