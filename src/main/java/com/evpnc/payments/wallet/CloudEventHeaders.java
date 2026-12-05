package com.evpnc.payments.wallet;

import com.fasterxml.jackson.annotation.JsonProperty;
import java.time.Instant;

public record CloudEventHeaders(
    @JsonProperty("ce_id") String ceId,
    @JsonProperty("ce_specversion") String ceSpecversion,
    @JsonProperty("ce_type") String ceType,
    @JsonProperty("ce_source") String ceSource,
    @JsonProperty("ce_time") Instant ceTime,
    @JsonProperty("ce_subject") String ceSubject,
    @JsonProperty("traceparent") String traceparent,
    @JsonProperty("correlationid") String correlationId,
    @JsonProperty("mandateid") String mandateId,
    @JsonProperty("dataclass") String dataClass,
    @JsonProperty("tenant_id") String tenantId
) {
}
