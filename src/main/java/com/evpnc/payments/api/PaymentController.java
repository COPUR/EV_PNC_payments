package com.evpnc.payments.api;

import com.evpnc.payments.api.PaymentDtos.AuthorizePaymentRequest;
import com.evpnc.payments.api.PaymentDtos.CaptureCdrRequest;
import com.evpnc.payments.api.PaymentDtos.DriverSpendResponse;
import com.evpnc.payments.api.PaymentDtos.PaymentResponse;
import com.evpnc.payments.outbox.OutboxRelayService;
import com.evpnc.payments.outbox.OutboxRelayService.FlushResult;
import com.evpnc.payments.outbox.OutboxRelayService.OutboxRelayStatusView;
import com.evpnc.payments.outbox.OutboxRelayService.RestartResult;
import com.evpnc.payments.outbox.OutboxRepository.OutboxEvent;
import com.evpnc.payments.outbox.OutboxRepository.OutboxStatus;
import com.evpnc.payments.service.PaymentOrchestrationService;
import java.time.LocalDate;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import org.springframework.format.annotation.DateTimeFormat;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.ObjectMapper;

/** Tenant-scoped REST API for EV-J4 payments, daily spend cap reads, and transactional outbox relay controls. */
@RestController
@RequestMapping("/v1/payments")
public class PaymentController {
    private final PaymentOrchestrationService svc;
    private final OutboxRelayService relay;
    private final ObjectMapper mapper;
    public PaymentController(PaymentOrchestrationService svc, OutboxRelayService relay, ObjectMapper mapper) {
        this.svc = Objects.requireNonNull(svc); this.relay = Objects.requireNonNull(relay);
        this.mapper = Objects.requireNonNull(mapper); }
    @PostMapping("/authorize") public ResponseEntity<PaymentResponse> authorize(@RequestHeader("X-Tenant-Id") String t,
            @RequestHeader(value = "Idempotency-Key", required = false) String idem,
            @RequestHeader(value = "X-Correlation-Id", required = false) String corr,
            @RequestHeader(value = "traceparent", required = false) String tr,
            @RequestHeader(value = HttpHeaders.AUTHORIZATION, required = false) String auth,
            @RequestBody AuthorizePaymentRequest req) { var r = svc.authorize(t, idem, corr, tr, auth, req);
        return ResponseEntity.status(r.created() ? HttpStatus.CREATED : HttpStatus.OK).body(r.response()); }
    @PostMapping("/cdrs") public ResponseEntity<PaymentResponse> captureCdr(@RequestHeader("X-Tenant-Id") String t,
            @RequestHeader(value = "X-Correlation-Id", required = false) String corr,
            @RequestHeader(value = "traceparent", required = false) String tr,
            @RequestHeader(value = HttpHeaders.AUTHORIZATION, required = false) String auth,
            @RequestBody CaptureCdrRequest req) { return ResponseEntity.ok(svc.captureCdr(t, corr, tr, auth, req)); }
    @GetMapping public ResponseEntity<List<PaymentResponse>> listPayments(@RequestHeader("X-Tenant-Id") String t,
            @RequestParam(required = false) String driverRef, @RequestParam(required = false) String cdrId) {
        return ResponseEntity.ok(svc.listPayments(t, driverRef, cdrId)); }
    @GetMapping("/{paymentId}") public ResponseEntity<PaymentResponse> getPayment(
            @RequestHeader("X-Tenant-Id") String t, @PathVariable("paymentId") String id) {
        return ResponseEntity.ok(svc.getPayment(t, id)); }
    @GetMapping("/drivers/{driverRef}/spend") public ResponseEntity<DriverSpendResponse> getDriverSpend(
            @RequestHeader("X-Tenant-Id") String t, @PathVariable("driverRef") String drv,
            @RequestParam(required = false) @DateTimeFormat(iso = DateTimeFormat.ISO.DATE) LocalDate date,
            @RequestParam(required = false) String currency) {
        return ResponseEntity.ok(svc.getDriverSpend(t, drv, date, currency)); }
    @GetMapping("/outbox/events") public ResponseEntity<List<OutboxEvent>> listOutboxEvents(
            @RequestHeader("X-Tenant-Id") String t, @RequestParam(required = false) String topic,
            @RequestParam(required = false) String status, @RequestParam(required = false) String aggregateId,
            @RequestParam(required = false) String driverRef, @RequestParam(defaultValue = "50") int limit) {
        String n = norm(t); if (limit < 1) { throw PaymentApiException.bad("INVALID_LIMIT", "limit >= 1"); }
        List<OutboxStatus> st; try { st = OutboxStatus.parseFilter(status); }
        catch (IllegalArgumentException ex) { throw PaymentApiException.bad("INVALID_OUTBOX_STATUS", "Bad status"); }
        return ResponseEntity.ok(relay.findEvents(n, topic, st, aggregateId, driverRef, limit)); }
    @GetMapping("/outbox/status") public ResponseEntity<OutboxRelayStatusView> outboxStatus(
            @RequestHeader("X-Tenant-Id") String t, @RequestParam(required = false) String driverRef,
            @RequestParam(required = false) String aggregateId) {
        return ResponseEntity.ok(relay.getStatus(norm(t), aggregateId, driverRef)); }
    @PostMapping("/outbox/relay/pause") public ResponseEntity<OutboxRelayStatusView> pauseRelay(
            @RequestHeader("X-Tenant-Id") String t) { return ResponseEntity.ok(relay.pause(norm(t))); }
    @PostMapping("/outbox/relay/resume") public ResponseEntity<OutboxRelayStatusView> resumeRelay(
            @RequestHeader("X-Tenant-Id") String t) { return ResponseEntity.ok(relay.resume(norm(t))); }
    @PostMapping({"/outbox/relay/flush", "/outbox/relay/run-once"}) public ResponseEntity<FlushResult> flushRelay(
            @RequestHeader("X-Tenant-Id") String t, @RequestBody(required = false) String body) {
        String n = norm(t); Object raw = jsonMap(body).get("maxEvents"); Integer max = null; if (raw != null) {
            if (raw instanceof Number num) { max = num.intValue(); } else {
                try { max = Integer.parseInt(String.valueOf(raw).trim()); }
                catch (NumberFormatException ex) { throw PaymentApiException.bad("INVALID_PARAMETER", "Bad int"); } }
            if (max < 1) { throw PaymentApiException.bad("INVALID_MAX_EVENTS", "maxEvents >= 1"); } }
        return ResponseEntity.ok(relay.flush(n, max)); }
    @PostMapping("/outbox/relay/restart") public ResponseEntity<RestartResult> restartRelay(
            @RequestHeader("X-Tenant-Id") String t, @RequestBody(required = false) String body) {
        String n = norm(t); Object raw = jsonMap(body).get("flushImmediately");
        boolean fn = raw == null || (raw instanceof Boolean b ? b : Boolean.parseBoolean(String.valueOf(raw)));
        return ResponseEntity.ok(relay.restart(n, fn)); }
    private Map<?, ?> jsonMap(String body) { if (body == null || body.isBlank()) { return Map.of(); }
        try { Map<?, ?> p = mapper.readValue(body, Map.class); return p == null ? Map.of() : p; }
        catch (JacksonException ex) { throw PaymentApiException.bad("INVALID_JSON", "Malformed JSON"); } }
    private static String norm(String t) { return PaymentOrchestrationService.normTenant(t); }
}
