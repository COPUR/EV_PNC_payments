package com.evpnc.payments.outbox;

import com.evpnc.payments.outbox.OutboxRepository.OutboxEvent;
import jakarta.annotation.PreDestroy;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.Supplier;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.PartitionInfo;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.DisconnectException;
import org.apache.kafka.common.errors.InvalidProducerEpochException;
import org.apache.kafka.common.errors.NetworkException;
import org.apache.kafka.common.errors.ProducerFencedException;
import org.apache.kafka.common.errors.RetriableException;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.header.internals.RecordHeader;
import org.apache.kafka.common.utils.Utils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.ObjectMapper;

/** Kafka {@link OutboxPublisher} with idempotent producer ({@code acks=all}) and {@code read_committed} tail scan. */
public class KafkaOutboxPublisher implements OutboxPublisher, AutoCloseable {
    private static final Logger log = LoggerFactory.getLogger(KafkaOutboxPublisher.class);
    private static final String SER = "org.apache.kafka.common.serialization.StringSerializer";
    private static final String DESER = "org.apache.kafka.common.serialization.StringDeserializer";
    private final ObjectMapper mapper;
    private final String bootstrapServers, clientId;
    private final int maxBlockMs, requestTimeoutMs, deliveryTimeoutMs, socketSetupTimeoutMs;
    private final long tailScanLimit;
    private final Supplier<Producer<String, String>> producerFactory;
    private final Supplier<Consumer<String, String>> consumerFactory;
    private final Object lock = new Object();
    private volatile Producer<String, String> producer;
    public KafkaOutboxPublisher(
            ObjectMapper om, String bs, String cid, int mb, int rt, int dt, int st, long tailScanLimit) {
        this(om, bs, cid, mb, rt, dt, st, tailScanLimit, null, null); }
    public KafkaOutboxPublisher(ObjectMapper om, String bs, String cid, int mb, int rt, int dt, int st,
            long tailScanLimit, Supplier<Producer<String, String>> pf, Supplier<Consumer<String, String>> cf) {
        this.mapper = Objects.requireNonNull(om); this.bootstrapServers = bs == null ? "" : bs.trim();
        this.clientId = (cid == null || cid.isBlank()) ? "con-payments-outbox" : cid.trim();
        this.maxBlockMs = Math.max(100, mb); this.requestTimeoutMs = Math.max(100, rt);
        this.deliveryTimeoutMs = Math.max(this.requestTimeoutMs, dt);
        this.socketSetupTimeoutMs = Math.max(100, st); this.tailScanLimit = Math.max(1L, tailScanLimit);
        this.producerFactory = pf != null ? pf : () -> new KafkaProducer<>(buildProducerConfig());
        this.consumerFactory = cf != null ? cf : () -> new KafkaConsumer<>(buildConsumerConfig()); }
    @Override public PublishReceipt publish(OutboxEvent ev) { Objects.requireNonNull(ev);
        if (bootstrapServers.isBlank()) { throw new OutboxPublishException("Kafka not configured", true); }
        var rec = new ProducerRecord<>(ev.topic(), null, ev.partitionKey(), ev.payloadJson(), headers(ev)); try {
            var md = getProducer().send(rec).get(Math.max(250L, deliveryTimeoutMs + 300L), TimeUnit.MILLISECONDS);
            return new PublishReceipt(md.partition(), md.offset()); } catch (InterruptedException ex) {
            Thread.currentThread().interrupt(); throw new OutboxPublishException("Interrupted", ex, true);
        } catch (TimeoutException | ExecutionException | KafkaException ex) {
            Throwable c = ex instanceof ExecutionException && ex.getCause() != null ? ex.getCause() : ex;
            if (isFencing(c)) { resetSession(); }
            throw new OutboxPublishException("Kafka fail: " + c.getMessage(), c, isRetriableKafkaThrowable(c)); } }
    @Override public Optional<PublishReceipt> findPublishedEvent(String topic, String partitionKey, UUID eventId) {
        if (bootstrapServers.isBlank()) { return Optional.empty(); }
        String expectedId = eventId.toString(); Duration apiTo = Duration.ofMillis(requestTimeoutMs);
        try (Consumer<String, String> c = consumerFactory.get()) {
            List<PartitionInfo> rawParts = c.partitionsFor(topic, apiTo);
            if (rawParts == null || rawParts.isEmpty()) { return Optional.empty(); }
            List<PartitionInfo> parts = new ArrayList<>(rawParts);
            parts.sort(Comparator.comparingInt(PartitionInfo::partition));
            byte[] kb = (partitionKey == null ? "" : partitionKey).getBytes(StandardCharsets.UTF_8);
            int idx = kb.length == 0 ? 0 : Utils.toPositive(Utils.murmur2(kb)) % parts.size();
            TopicPartition tp = new TopicPartition(topic, parts.get(idx).partition()); c.assign(List.of(tp));
            long begin = c.beginningOffsets(List.of(tp), apiTo).getOrDefault(tp, 0L);
            long end = c.endOffsets(List.of(tp), apiTo).getOrDefault(tp, 0L);
            if (end <= begin) { return Optional.empty(); } c.seek(tp, Math.max(begin, end - tailScanLimit));
            long dl = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(Math.max(500L, deliveryTimeoutMs));
            for (int empty = 0; System.nanoTime() < dl; ) { var recs = c.poll(Duration.ofMillis(100));
                for (var r : recs.records(tp)) {
                    if (matches(r, expectedId)) { return Optional.of(new PublishReceipt(r.partition(), r.offset())); }
                } if (c.position(tp) >= end || (recs.isEmpty() && ++empty >= 3)) { break; }
                if (!recs.isEmpty()) { empty = 0; } } return Optional.empty(); } catch (KafkaException ex) {
            if (isRetriableKafkaThrowable(ex)) {
                throw new OutboxPublishException("Kafka unreachable: " + ex.getMessage(), ex, true); }
            log.warn("Tail check error topic={}: {}", topic, ex.getMessage()); return Optional.empty(); } }
    @Override public void resetSession() {
        synchronized (lock) { var active = this.producer; this.producer = null; if (active != null) {
                try { active.close(Duration.ofSeconds(2)); }
                catch (RuntimeException ex) { log.warn("Failed closing producer: {}", ex.getMessage()); } } } }
    @PreDestroy @Override public void close() { resetSession(); }
    Map<String, Object> buildProducerConfig() {
        return cfg("client.id", clientId, "key.serializer", SER, "value.serializer", SER, "acks", "all",
                "enable.idempotence", true, "retries", Integer.MAX_VALUE, "linger.ms", 0,
                "max.in.flight.requests.per.connection", 5, "max.block.ms", maxBlockMs,
                "request.timeout.ms", requestTimeoutMs, "delivery.timeout.ms", deliveryTimeoutMs,
                "retry.backoff.ms", 100, "retry.backoff.max.ms", 500, "reconnect.backoff.ms", 100,
                "reconnect.backoff.max.ms", 1000); }
    Map<String, Object> buildConsumerConfig() {
        return cfg("client.id", clientId + "-tail-check", "key.deserializer", DESER, "value.deserializer", DESER,
                "enable.auto.commit", false, "isolation.level", "read_committed",
                "request.timeout.ms", requestTimeoutMs,
                "default.api.timeout.ms", Math.max(requestTimeoutMs, deliveryTimeoutMs)); }
    private Map<String, Object> cfg(Object... kv) { Map<String, Object> m = new LinkedHashMap<>();
        m.put("bootstrap.servers", bootstrapServers); m.put("socket.connection.setup.timeout.ms", socketSetupTimeoutMs);
        m.put("socket.connection.setup.timeout.max.ms", Math.max(socketSetupTimeoutMs, maxBlockMs));
        for (int i = 0; i + 1 < kv.length; i += 2) { m.put(String.valueOf(kv[i]), kv[i + 1]); } return m; }
    private Producer<String, String> getProducer() {
        var ex = this.producer; if (ex != null) { return ex; } synchronized (lock) {
            if (this.producer == null) { this.producer = producerFactory.get(); } return this.producer; } }
    private List<Header> headers(OutboxEvent ev) { Map<String, String> map = new LinkedHashMap<>();
        if (ev.headersJson() != null && !ev.headersJson().isBlank()) {
            try { Map<?, ?> p = mapper.readValue(ev.headersJson(), Map.class); if (p != null) { p.forEach((k, v) -> {
                if (k != null && v != null) { map.put(String.valueOf(k), String.valueOf(v)); } }); }
            } catch (JacksonException ignored) { /* ignore malformed headers */ } }
        OutboxSupport.applyDefaultCloudEventHeaders(map, ev.eventId(), ev.topic(), ev.createdAt(), ev.aggregateId(),
                OutboxSupport.resolveOrGenerateTraceparent(ev.traceparent()), ev.correlationId(), ev.tenantId(), false);
        map.put("outbox_sequence_no", Long.toString(ev.sequenceNo())); List<Header> out = new ArrayList<>(map.size());
        map.forEach((k, v) -> out.add(new RecordHeader(k, v.getBytes(StandardCharsets.UTF_8)))); return out; }
    private boolean matches(ConsumerRecord<String, String> rec, String expectedId) {
        Header h = rec.headers().lastHeader("ce_id"); if (h == null) { h = rec.headers().lastHeader("event_id"); }
        if (h != null && h.value() != null
                && expectedId.equalsIgnoreCase(new String(h.value(), StandardCharsets.UTF_8).trim())) { return true; }
        if (rec.value() != null && !rec.value().isBlank()) {
            try { Map<?, ?> p = mapper.readValue(rec.value(), Map.class);
                Object pid = p != null ? p.get("eventId") : null;
                return pid != null && expectedId.equalsIgnoreCase(String.valueOf(pid));
            } catch (JacksonException ignored) { /* ignore non-json */ } } return false; }
    private static boolean isFencing(Throwable t) { for (Throwable c = t; c != null; c = c.getCause()) {
            if (c instanceof ProducerFencedException || c instanceof InvalidProducerEpochException) { return true; } }
        return false; }
    static boolean isRetriableKafkaThrowable(Throwable t) { for (Throwable c = t; c != null; c = c.getCause()) {
            if (c instanceof RetriableException || c instanceof org.apache.kafka.common.errors.TimeoutException
                    || c instanceof TimeoutException || c instanceof NetworkException
                    || c instanceof DisconnectException
                    || (c instanceof OutboxPublishException ope && ope.isBrokerRetriable())) { return true; } }
        return false; }
}
