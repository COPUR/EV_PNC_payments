package com.evpnc.payments.config;

import com.evpnc.payments.client.PaymentIntegrationClients;
import com.evpnc.payments.outbox.InMemoryOutboxRepository;
import com.evpnc.payments.outbox.KafkaOutboxPublisher;
import com.evpnc.payments.outbox.OutboxPublisher;
import com.evpnc.payments.outbox.OutboxRelayService;
import com.evpnc.payments.outbox.OutboxRepository;
import com.evpnc.payments.outbox.OutboxSchemaMigrationRunner;
import com.evpnc.payments.outbox.OutboxSupport;
import com.evpnc.payments.outbox.PostgresOutboxRepository;
import com.evpnc.payments.psp.DryRunPspAdapter;
import com.evpnc.payments.psp.PaymentProviderPort;
import com.evpnc.payments.service.PaymentOrchestrationService;
import com.evpnc.payments.store.InMemoryPaymentRepository;
import com.evpnc.payments.store.PaymentRepository;
import com.evpnc.payments.store.PostgresPaymentRepository;
import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import java.time.Clock;
import java.util.Arrays;
import java.util.List;
import javax.sql.DataSource;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnExpression;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.transaction.PlatformTransactionManager;
import tools.jackson.databind.ObjectMapper;

/** Twelve-Factor Spring configuration wiring shared {@link DataSource}, dual-mode stores, PSP, clients, and relay. */
@Configuration
public class PaymentsConfiguration {
    @Bean Clock paymentsClock() { return Clock.systemUTC(); }
    @Bean(destroyMethod = "close")
    @ConditionalOnExpression("!'${payments.storage.database-url:}'.trim().isEmpty()")
    HikariDataSource primaryDataSource(@Value("${payments.storage.database-url:}") String url,
            @Value("${payments.storage.database-user:}") String user,
            @Value("${payments.storage.database-password:}") String pass) { HikariConfig c = new HikariConfig();
        c.setJdbcUrl(url == null ? "" : url.trim()); c.setUsername(user == null ? "" : user.trim());
        c.setPassword(pass == null ? "" : pass); c.setMaximumPoolSize(6); c.setMinimumIdle(1);
        c.setConnectionTimeout(5000L); c.setPoolName("con-payments-primary-hikari"); return new HikariDataSource(c); }
    @Bean @ConditionalOnBean(DataSource.class)
    PlatformTransactionManager transactionManager(DataSource ds) { return new DataSourceTransactionManager(ds); }
    public @Bean OutboxRepository outboxRepository(Clock clk, ObjectProvider<DataSource> dsP,
            @Value("${payments.storage.database-required:false}") boolean req) {
        DataSource ds = requireDsIfNeeded(dsP, req); if (ds == null) { return new InMemoryOutboxRepository(clk); }
        OutboxSchemaMigrationRunner.migrate(ds); return new PostgresOutboxRepository(ds, clk); }
    public @Bean PaymentRepository paymentRepository(ObjectProvider<DataSource> dsP,
            @Value("${payments.storage.database-required:false}") boolean req) {
        DataSource ds = requireDsIfNeeded(dsP, req);
        return ds == null ? new InMemoryPaymentRepository() : new PostgresPaymentRepository(ds); }
    public static DataSource requireDsIfNeeded(ObjectProvider<DataSource> dsP, boolean req) {
        DataSource ds = dsP.getIfAvailable();
        if (ds == null && req) { throw new IllegalStateException("DATABASE_URL required when DATABASE_REQUIRED=true"); }
        return ds; }
    @Bean OutboxPublisher outboxPublisher(ObjectMapper om, @Value("${payments.kafka.bootstrap-servers:}") String bs,
            @Value("${payments.kafka.client-id:con-payments-outbox}") String cid,
            @Value("${payments.kafka.max-block-ms:800}") int mb,
            @Value("${payments.kafka.request-timeout-ms:700}") int rt,
            @Value("${payments.kafka.delivery-timeout-ms:1000}") int dt,
            @Value("${payments.kafka.socket-setup-timeout-ms:700}") int st,
            @Value("${payments.outbox.tail-scan-limit:200}") long tsl) {
        return new KafkaOutboxPublisher(om, bs, cid, mb, rt, dt, st, tsl); }
    @Bean OutboxRelayService outboxRelayService(OutboxRepository r, OutboxPublisher p, Clock clk,
            @Value("${payments.outbox.relay-producers:payments}") String pr,
            @Value("${payments.outbox.relay-enabled:false}") boolean en,
            @Value("${payments.outbox.poll-interval-ms:500}") long pm,
            @Value("${payments.outbox.batch-size:20}") int bs, @Value("${payments.outbox.lease-seconds:10}") int ls,
            @Value("${payments.outbox.retry-delay-ms:500}") long rm,
            @Value("${payments.outbox.max-retry-delay-ms:5000}") long mrm) {
        List<String> list = Arrays.stream((pr == null ? "" : pr).split(","))
                .map(String::trim).filter(s -> !s.isEmpty()).distinct().toList();
        return new OutboxRelayService(r, p, clk, list.isEmpty() ? List.of(OutboxSupport.PRODUCER_PAYMENTS) : list,
                en, pm, bs, ls, rm, mrm); }
    @Bean PaymentProviderPort paymentProviderPort(@Value("${payments.psp.mode:dry-run}") String mode,
            @Value("${payments.app.env-profile:local}") String env,
            @Value("${payments.psp.fault-injection-enabled:false}") boolean fault,
            @Value("${payments.psp.live-base-url:}") String url, @Value("${payments.psp.live-api-key:}") String key) {
        return new DryRunPspAdapter(mode, env, fault, url, key); }
    @Bean PaymentIntegrationClients paymentIntegrationClients(@Value("${payments.clients.decision-base-url:}") String d,
            @Value("${payments.clients.invoicing-base-url:}") String i, ObjectMapper om,
            @Value("${payments.clients.timeout-ms:3000}") long ms,
            @Value("${payments.clients.allow-blank-decision-for-test:false}") boolean allowBlank,
            @Value("${payments.app.env-profile:local}") String env) {
        return new PaymentIntegrationClients(d, i, om, ms, allowBlank && "test".equalsIgnoreCase(env.trim())); }
    @Bean PaymentOrchestrationService paymentOrchestrationService(PaymentRepository pr, OutboxRepository or,
            PaymentProviderPort psp, PaymentIntegrationClients cl, ObjectMapper om, Clock clk,
            ObjectProvider<PlatformTransactionManager> tx,
            @Value("${payments.kafka.topics.payment-state-changed:ev.payment.payment-state-changed.v1}") String top,
            @Value("${payments.wallet.daily-spend-cap-minor:150000}") long cap,
            @Value("${payments.wallet.spend-timezone:Europe/Istanbul}") String tz,
            @Value("${payments.psp.max-capture-attempts:3}") int att,
            @Value("${payments.psp.retry-backoff-ms:25}") long back,
            @Value("${payments.outbox.max-attempts:0}") int maxOut) {
        return new PaymentOrchestrationService(pr, or, psp, cl, om, clk, tx.getIfAvailable(),
                top, cap, tz, att, back, maxOut); }
}
