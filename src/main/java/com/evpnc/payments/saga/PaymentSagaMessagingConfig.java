package com.evpnc.payments.saga;

import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.scheduling.annotation.EnableScheduling;

/**
 * Declares canonical Kafka topics and scheduled outbox relay support for the EV_PNC payment saga.
 */
@Configuration
@EnableScheduling
public class PaymentSagaMessagingConfig {

    public static final String TOPIC_CDR_RECEIVED = "ev.roaming.cdr-received.v1";
    public static final String TOPIC_PAYMENT_STATE_CHANGED = "ev.payment.payment-state-changed.v1";

    @Bean
    NewTopic cdrReceivedTopic(
        @Value("${payments.saga.kafka.topic-partitions:1}") int partitions,
        @Value("${payments.saga.kafka.topic-replicas:1}") int replicas
    ) {
        return TopicBuilder.name(TOPIC_CDR_RECEIVED)
            .partitions(partitions)
            .replicas(replicas)
            .build();
    }

    @Bean
    NewTopic paymentStateChangedTopic(
        @Value("${payments.saga.kafka.topic-partitions:1}") int partitions,
        @Value("${payments.saga.kafka.topic-replicas:1}") int replicas
    ) {
        return TopicBuilder.name(TOPIC_PAYMENT_STATE_CHANGED)
            .partitions(partitions)
            .replicas(replicas)
            .build();
    }
}
