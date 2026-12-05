package com.evpnc.payments.security;

import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import java.io.IOException;
import java.security.MessageDigest;
import java.security.cert.X509Certificate;
import java.time.Clock;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Date;
import java.util.List;
import java.util.Locale;
import java.util.Objects;
import java.util.Set;
import org.springframework.security.access.AccessDeniedException;
import org.springframework.security.authentication.UsernamePasswordAuthenticationToken;
import org.springframework.security.core.AuthenticationException;
import org.springframework.security.core.authority.SimpleGrantedAuthority;
import org.springframework.security.core.context.SecurityContextHolder;
import org.springframework.security.web.AuthenticationEntryPoint;
import org.springframework.security.web.access.AccessDeniedHandler;
import org.springframework.web.filter.OncePerRequestFilter;

public class PaymentsSecurityFilter extends OncePerRequestFilter {

    private static final String X509_ATTR = "jakarta.servlet.request.X509Certificate";

    private final BearerJwtVerifier jwtVerifier;
    private final Clock clock;
    private final AuthenticationEntryPoint authenticationEntryPoint;
    private final AccessDeniedHandler accessDeniedHandler;
    private final boolean trustForwardedClientCertHeaders;
    private final Set<String> trustedProxyAddresses;

    public PaymentsSecurityFilter(
        BearerJwtVerifier jwtVerifier,
        Clock clock,
        AuthenticationEntryPoint authenticationEntryPoint,
        AccessDeniedHandler accessDeniedHandler
    ) {
        this(
            jwtVerifier,
            clock,
            authenticationEntryPoint,
            accessDeniedHandler,
            false,
            Set.of()
        );
    }

    public PaymentsSecurityFilter(
        BearerJwtVerifier jwtVerifier,
        Clock clock,
        AuthenticationEntryPoint authenticationEntryPoint,
        AccessDeniedHandler accessDeniedHandler,
        boolean trustForwardedClientCertHeaders,
        Set<String> trustedProxyAddresses
    ) {
        this.jwtVerifier = Objects.requireNonNull(jwtVerifier, "jwtVerifier must not be null");
        this.clock = Objects.requireNonNull(clock, "clock must not be null");
        this.authenticationEntryPoint = Objects.requireNonNull(
            authenticationEntryPoint,
            "authenticationEntryPoint must not be null"
        );
        this.accessDeniedHandler = Objects.requireNonNull(
            accessDeniedHandler,
            "accessDeniedHandler must not be null"
        );
        this.trustForwardedClientCertHeaders = trustForwardedClientCertHeaders;
        this.trustedProxyAddresses = Set.copyOf(
            Objects.requireNonNull(trustedProxyAddresses, "trustedProxyAddresses must not be null")
        );
    }

    @Override
    protected boolean shouldNotFilter(HttpServletRequest request) {
        String uri = request.getRequestURI();
        return uri != null && (uri.equals("/actuator/health") || uri.startsWith("/actuator/health/"));
    }

    @Override
    protected void doFilterInternal(
        HttpServletRequest request,
        HttpServletResponse response,
        FilterChain filterChain
    ) throws ServletException, IOException {
        try {
            Instant now = clock.instant();
            JwtAccessClaims claims = jwtVerifier.verify(request.getHeader("Authorization"), now);
            verifyMutualTls(request, claims, now);

            String tenantHeader = request.getHeader("X-Tenant-Id");
            if (claims.tenantId().isPresent()
                && tenantHeader != null
                && !tenantHeader.isBlank()
                && !claims.tenantId().get().equals(tenantHeader)) {
                throw new AccessDeniedException("Token tenant_id claim does not match X-Tenant-Id");
            }

            List<SimpleGrantedAuthority> authorities = new ArrayList<>();
            for (String role : claims.roles()) {
                String normalized = role.startsWith("ROLE_") ? role : "ROLE_" + role.toUpperCase(Locale.ROOT);
                authorities.add(new SimpleGrantedAuthority(normalized));
            }
            for (String scope : claims.scopes()) {
                String normalized = scope.startsWith("SCOPE_") ? scope : "SCOPE_" + scope;
                authorities.add(new SimpleGrantedAuthority(normalized));
            }

            UsernamePasswordAuthenticationToken auth =
                new UsernamePasswordAuthenticationToken(claims.subject(), null, authorities);
            SecurityContextHolder.getContext().setAuthentication(auth);
            filterChain.doFilter(request, response);
        } catch (AuthenticationException ex) {
            SecurityContextHolder.clearContext();
            authenticationEntryPoint.commence(request, response, ex);
        } catch (AccessDeniedException ex) {
            SecurityContextHolder.clearContext();
            accessDeniedHandler.handle(request, response, ex);
        }
    }

    private void verifyMutualTls(
        HttpServletRequest request,
        JwtAccessClaims claims,
        Instant now
    ) {
        Object attr = request.getAttribute(X509_ATTR);
        if (attr instanceof X509Certificate[] certs && certs.length > 0) {
            X509Certificate clientCert = certs[0];
            try {
                clientCert.checkValidity(Date.from(now));
            } catch (Exception ex) {
                throw new PaymentsAuthenticationException("Client mTLS certificate expired or not yet valid", ex);
            }
            if (clientCert.getSubjectX500Principal() == null
                || clientCert.getSubjectX500Principal().getName().isBlank()) {
                throw new PaymentsAuthenticationException("Client mTLS certificate missing subject DN");
            }
            if (claims.certThumbprint().isPresent()) {
                String thumbprint = sha256Thumbprint(clientCert);
                if (!claims.certThumbprint().get().equals(thumbprint)) {
                    throw new PaymentsAuthenticationException(
                        "JWT cnf.x5t#S256 does not match mTLS client certificate"
                    );
                }
            }
            return;
        }

        if (trustForwardedClientCertHeaders && isTrustedProxy(request.getRemoteAddr())) {
            String xfcc = request.getHeader("X-Forwarded-Client-Cert");
            if (xfcc != null
                && !xfcc.isBlank()
                && (xfcc.contains("Subject=") || xfcc.contains("URI=") || xfcc.contains("Hash="))) {
                if (claims.certThumbprint().isPresent()
                    && !xfcc.contains("Hash=" + claims.certThumbprint().get())) {
                    throw new PaymentsAuthenticationException(
                        "X-Forwarded-Client-Cert hash does not match JWT cnf.x5t#S256"
                    );
                }
                return;
            }

            String dnHeader = request.getHeader("X-Client-Cert-DN");
            if (dnHeader != null && !dnHeader.isBlank()) {
                if (claims.certThumbprint().isPresent()) {
                    throw new PaymentsAuthenticationException(
                        "Certificate-bound JWT requires X509 client certificate or X-Forwarded-Client-Cert hash"
                    );
                }
                return;
            }
        }

        throw new PaymentsAuthenticationException("Missing verified mTLS client certificate");
    }

    private boolean isTrustedProxy(String remoteAddr) {
        if (remoteAddr == null || remoteAddr.isBlank() || trustedProxyAddresses.isEmpty()) {
            return false;
        }
        String normalized = normalizeLoopback(remoteAddr.trim());
        for (String trusted : trustedProxyAddresses) {
            if (!trusted.isBlank() && normalizeLoopback(trusted.trim()).equals(normalized)) {
                return true;
            }
        }
        return false;
    }

    private static String normalizeLoopback(String addr) {
        return "0:0:0:0:0:0:0:1".equals(addr) ? "::1" : addr;
    }

    private static String sha256Thumbprint(X509Certificate cert) {
        try {
            byte[] digest = MessageDigest.getInstance("SHA-256").digest(cert.getEncoded());
            return Base64.getUrlEncoder().withoutPadding().encodeToString(digest);
        } catch (Exception ex) {
            throw new PaymentsAuthenticationException("Failed to compute client certificate thumbprint", ex);
        }
    }
}
