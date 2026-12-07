package com.evpnc.payments.api;

import com.evpnc.payments.wallet.CaptureCompensatedException;
import com.evpnc.payments.wallet.ConsentRevokedException;
import com.evpnc.payments.wallet.PspGatewayException;
import com.evpnc.payments.wallet.SpendCapExceededException;
import com.evpnc.payments.wallet.WalletConflictException;
import com.evpnc.payments.wallet.WalletNotFoundException;
import jakarta.servlet.http.HttpServletRequest;
import java.net.URI;
import java.util.stream.Collectors;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.http.converter.HttpMessageNotReadableException;
import org.springframework.security.access.AccessDeniedException;
import org.springframework.web.HttpMediaTypeNotSupportedException;
import org.springframework.web.HttpRequestMethodNotSupportedException;
import org.springframework.web.bind.MethodArgumentNotValidException;
import org.springframework.web.bind.MissingRequestHeaderException;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;
import org.springframework.web.servlet.resource.NoResourceFoundException;

@RestControllerAdvice
public class GlobalExceptionHandler {

    private static final Logger LOG = LoggerFactory.getLogger(GlobalExceptionHandler.class);
    private static final String PROBLEM_BASE_URI = "https://api.payments.evpnc.example/problems/";

    @ExceptionHandler(WalletNotFoundException.class)
    public ResponseEntity<ProblemDetailsResponse> handleNotFound(
        WalletNotFoundException ex,
        HttpServletRequest request
    ) {
        return buildProblem(
            HttpStatus.NOT_FOUND,
            "resource_not_found",
            "Resource Not Found",
            ex.getMessage(),
            request
        );
    }

    @ExceptionHandler(ConsentRevokedException.class)
    public ResponseEntity<ProblemDetailsResponse> handleConsentRevoked(
        ConsentRevokedException ex,
        HttpServletRequest request
    ) {
        return buildProblem(
            HttpStatus.FORBIDDEN,
            "consent_revoked",
            "Consent Or Mandate Revoked",
            ex.getMessage(),
            request
        );
    }

    @ExceptionHandler(AccessDeniedException.class)
    public ResponseEntity<ProblemDetailsResponse> handleAccessDenied(
        AccessDeniedException ex,
        HttpServletRequest request
    ) {
        return buildProblem(
            HttpStatus.FORBIDDEN,
            "forbidden",
            "Forbidden",
            ex.getMessage(),
            request
        );
    }

    @ExceptionHandler(SpendCapExceededException.class)
    public ResponseEntity<ProblemDetailsResponse> handleSpendCapExceeded(
        SpendCapExceededException ex,
        HttpServletRequest request
    ) {
        return buildProblem(
            HttpStatus.valueOf(422),
            "spend_cap_exceeded",
            "Spend Cap Exceeded",
            ex.getMessage(),
            request
        );
    }

    @ExceptionHandler(WalletConflictException.class)
    public ResponseEntity<ProblemDetailsResponse> handleConflict(
        WalletConflictException ex,
        HttpServletRequest request
    ) {
        return buildProblem(
            HttpStatus.CONFLICT,
            "conflict",
            "State Or Idempotency Conflict",
            ex.getMessage(),
            request
        );
    }

    @ExceptionHandler(CaptureCompensatedException.class)
    public ResponseEntity<ProblemDetailsResponse> handleCaptureCompensated(
        CaptureCompensatedException ex,
        HttpServletRequest request
    ) {
        return buildProblem(
            HttpStatus.BAD_GATEWAY,
            "psp_capture_failed_compensated",
            "PSP Capture Failed — Hold Released",
            ex.getMessage(),
            request
        );
    }

    @ExceptionHandler(PspGatewayException.class)
    public ResponseEntity<ProblemDetailsResponse> handlePspGateway(
        PspGatewayException ex,
        HttpServletRequest request
    ) {
        return buildProblem(
            HttpStatus.BAD_GATEWAY,
            "psp_gateway_error",
            "PSP Gateway Error",
            ex.getMessage(),
            request
        );
    }

    @ExceptionHandler(MethodArgumentNotValidException.class)
    public ResponseEntity<ProblemDetailsResponse> handleValidation(
        MethodArgumentNotValidException ex,
        HttpServletRequest request
    ) {
        String detail = ex.getBindingResult().getFieldErrors().stream()
            .map(err -> err.getField() + ": " + err.getDefaultMessage())
            .collect(Collectors.joining("; "));
        if (detail.isBlank()) {
            detail = "Request validation failed";
        }
        return buildProblem(
            HttpStatus.BAD_REQUEST,
            "validation_failed",
            "Validation Failed",
            detail,
            request
        );
    }

    @ExceptionHandler(MissingRequestHeaderException.class)
    public ResponseEntity<ProblemDetailsResponse> handleMissingHeader(
        MissingRequestHeaderException ex,
        HttpServletRequest request
    ) {
        return buildProblem(
            HttpStatus.BAD_REQUEST,
            "missing_required_header",
            "Missing Required Header",
            "Required header '" + ex.getHeaderName() + "' is missing",
            request
        );
    }

    @ExceptionHandler({IllegalArgumentException.class, HttpMessageNotReadableException.class})
    public ResponseEntity<ProblemDetailsResponse> handleBadRequest(
        Exception ex,
        HttpServletRequest request
    ) {
        String detail = ex instanceof HttpMessageNotReadableException
            ? "Malformed JSON request payload"
            : safeDetail(ex.getMessage(), "Invalid request parameters");
        return buildProblem(
            HttpStatus.BAD_REQUEST,
            "invalid_request",
            "Invalid Request",
            detail,
            request
        );
    }

    @ExceptionHandler(NoResourceFoundException.class)
    public ResponseEntity<ProblemDetailsResponse> handleResourceNotFound(
        NoResourceFoundException ex,
        HttpServletRequest request
    ) {
        return buildProblem(
            HttpStatus.NOT_FOUND,
            "resource_not_found",
            "Resource Not Found",
            "Endpoint not found",
            request
        );
    }

    @ExceptionHandler(HttpRequestMethodNotSupportedException.class)
    public ResponseEntity<ProblemDetailsResponse> handleMethodNotAllowed(
        HttpRequestMethodNotSupportedException ex,
        HttpServletRequest request
    ) {
        return buildProblem(
            HttpStatus.METHOD_NOT_ALLOWED,
            "method_not_allowed",
            "Method Not Allowed",
            "HTTP method not supported for this endpoint",
            request
        );
    }

    @ExceptionHandler(HttpMediaTypeNotSupportedException.class)
    public ResponseEntity<ProblemDetailsResponse> handleUnsupportedMediaType(
        HttpMediaTypeNotSupportedException ex,
        HttpServletRequest request
    ) {
        return buildProblem(
            HttpStatus.UNSUPPORTED_MEDIA_TYPE,
            "unsupported_media_type",
            "Unsupported Media Type",
            "Content-Type must be application/json",
            request
        );
    }

    @ExceptionHandler(Exception.class)
    public ResponseEntity<ProblemDetailsResponse> handleUnexpected(
        Exception ex,
        HttpServletRequest request
    ) {
        LOG.error("Unhandled exception at payments HTTP boundary: {}", ex.getClass().getSimpleName());
        return buildProblem(
            HttpStatus.INTERNAL_SERVER_ERROR,
            "internal_error",
            "Internal Server Error",
            "An unexpected internal error occurred",
            request
        );
    }

    private static ResponseEntity<ProblemDetailsResponse> buildProblem(
        HttpStatus status,
        String code,
        String title,
        String detail,
        HttpServletRequest request
    ) {
        String requestId = request.getHeader("X-Request-ID");
        if (requestId != null && requestId.isBlank()) {
            requestId = null;
        }
        ProblemDetailsResponse body = new ProblemDetailsResponse(
            URI.create(PROBLEM_BASE_URI + code),
            title,
            status.value(),
            code,
            detail,
            request.getRequestURI(),
            requestId
        );
        return ResponseEntity.status(status)
            .contentType(MediaType.APPLICATION_PROBLEM_JSON)
            .body(body);
    }

    private static String safeDetail(String raw, String fallback) {
        return (raw == null || raw.isBlank()) ? fallback : raw;
    }
}
