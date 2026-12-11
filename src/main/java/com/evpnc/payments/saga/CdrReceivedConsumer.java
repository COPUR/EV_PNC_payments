package com.evpnc.payments.saga;

import java.nio.charset.StandardCharsets;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.header.Header;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
import tools.jackson.databind.ObjectMapper;

/**
 * Idempotent Kafka consumer for {@code ev.roaming.cdr-received.v1} triggering final PSP capture and outbox relay.
 */
@Component
public class CdrReceivedConsumer {

    private final PersistentPaymentSagaService sagaService;
    private final PaymentOutboxRelay outboxRelay;
    private final ObjectMapper objectMapper;

    public CdrReceivedConsumer(
        PersistentPaymentSagaService sagaService,
        PaymentOutboxRelay outboxRelay,
        ObjectMapper objectMapper
    ) {
        this.sagaService = sagaService;
        this.outboxRelay = outboxRelay;
        this.objectMapper = objectMapper;
    }

    @KafkaListener(
        topics = PaymentSagaMessagingConfig.TOPIC_CDR_RECEIVED,
        groupId = "${spring.kafka.consumer.group-id:ev-pnc-payments}"
    )
    public void onCdrReceived(ConsumerRecord<String, String> record) {
        String ceId = extractCeId(record);
        CdrReceivedPayload payload = objectMapper.readValue(record.value(), CdrReceivedPayload.class);
        sagaService.captureFromCdr(ceId, payload.paymentId(), payload.finalCdrMinor());
        outboxRelay.relayPending();
    }

    private static String extractCeId(ConsumerRecord<String, String> record) {
        Header header = record.headers().lastHeader(PaymentOutboxRelay.HEADER_CE_ID);
        if (header != null && header.value() != null) {
            String value = new String(header.value(), StandardCharsets.UTF_8);
            if (!value.isBlank()) {
                return value;
            }
        }
        return record.topic() + ":" + record.partition() + ":" + record.offset();
    }
}
