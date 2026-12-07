package com.evpnc.payments.api;

import java.net.URI;

public record ProblemDetailsResponse(
    URI type,
    String title,
    int status,
    String code,
    String detail,
    String instance,
    String requestId
) {
}
