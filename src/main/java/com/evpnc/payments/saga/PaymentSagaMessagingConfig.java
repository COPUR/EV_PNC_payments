package com.evpnc.payments.saga;

import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;

/**
 * Declares canonical Kafka topics for the EV_PNC payment saga and transactional outbox.
 */
@Configuration
public class PaymentSagaMessagingConfig {

    public static final String TOPIC_CDR_RECEIVED = "ev.roaming.cdr-received.v1";
    public static final String TOPIC_PAYMENT_STATE_CHANGED = "ev.payment.payment-state-changed.v1";

    @Bean
    NewTopic cdrReceivedTopic() {
        return TopicBuilder.name(TOPIC_CDR_RECEIVED)
            .partitions(1)
            .replicas(1)
            .build();
    }

    @Bean
    NewTopic paymentStateChangedTopic() {
        return TopicBuilder.name(TOPIC_PAYMENT_STATE_CHANGED)
            .partitions(1)
            .replicas(1)
            .build();
    }
}
