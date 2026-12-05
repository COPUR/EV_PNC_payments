package com.evpnc.payments.security;

import com.evpnc.payments.api.ProblemDetailsResponse;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import java.io.IOException;
import java.net.URI;
import java.security.KeyFactory;
import java.security.interfaces.RSAPublicKey;
import java.security.spec.X509EncodedKeySpec;
import java.time.Clock;
import java.util.Base64;
import java.util.List;
import java.util.Set;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.security.config.annotation.method.configuration.EnableMethodSecurity;
import org.springframework.security.config.annotation.web.builders.HttpSecurity;
import org.springframework.security.config.annotation.web.configuration.EnableWebSecurity;
import org.springframework.security.config.annotation.web.configurers.AbstractHttpConfigurer;
import org.springframework.security.config.http.SessionCreationPolicy;
import org.springframework.security.web.AuthenticationEntryPoint;
import org.springframework.security.web.SecurityFilterChain;
import org.springframework.security.web.access.AccessDeniedHandler;
import org.springframework.security.web.authentication.UsernamePasswordAuthenticationFilter;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.json.JsonMapper;

@Configuration
@EnableWebSecurity
@EnableMethodSecurity
public class PaymentsSecurityConfig {

    private static final String PROBLEM_BASE_URI = "https://api.payments.evpnc.example/problems/";

    @Bean
    public BearerJwtVerifier bearerJwtVerifier(
        ObjectProvider<RSAPublicKey> rsaPublicKeyProvider,
        ObjectProvider<ObjectMapper> objectMapperProvider,
        @Value("${payments.security.jwt.public-key-pem:}") String publicKeyPem
    ) {
        ObjectMapper mapper = objectMapperProvider.getIfAvailable(() -> JsonMapper.builder().build());
        RSAPublicKey key = rsaPublicKeyProvider.getIfAvailable();
        if (key == null && publicKeyPem != null && !publicKeyPem.isBlank()) {
            key = parseRsaPublicKeyPem(publicKeyPem);
        }
        return new RsaBearerJwtVerifier(key, mapper);
    }

    public static RSAPublicKey parseRsaPublicKeyPem(String pem) {
        try {
            String normalized = pem
                .replace("\\n", "\n")
                .replace("-----BEGIN PUBLIC KEY-----", "")
                .replace("-----END PUBLIC KEY-----", "")
                .replaceAll("\\s+", "");
            byte[] der = Base64.getDecoder().decode(normalized);
            return (RSAPublicKey) KeyFactory.getInstance("RSA").generatePublic(new X509EncodedKeySpec(der));
        } catch (Exception ex) {
            throw new IllegalStateException("Invalid payments.security.jwt.public-key-pem configuration", ex);
        }
    }

    @Bean
    public AuthenticationEntryPoint paymentsAuthenticationEntryPoint(
        ObjectProvider<ObjectMapper> objectMapperProvider
    ) {
        ObjectMapper mapper = objectMapperProvider.getIfAvailable(() -> JsonMapper.builder().build());
        return (request, response, authException) -> writeProblem(
            request,
            response,
            mapper,
            HttpStatus.UNAUTHORIZED,
            "unauthorized",
            "Unauthorized",
            authException.getMessage()
        );
    }

    @Bean
    public AccessDeniedHandler paymentsAccessDeniedHandler(
        ObjectProvider<ObjectMapper> objectMapperProvider
    ) {
        ObjectMapper mapper = objectMapperProvider.getIfAvailable(() -> JsonMapper.builder().build());
        return (request, response, accessDeniedException) -> writeProblem(
            request,
            response,
            mapper,
            HttpStatus.FORBIDDEN,
            "forbidden",
            "Forbidden",
            accessDeniedException.getMessage()
        );
    }

    @Bean
    public PaymentsSecurityFilter paymentsSecurityFilter(
        BearerJwtVerifier bearerJwtVerifier,
        ObjectProvider<Clock> clockProvider,
        AuthenticationEntryPoint paymentsAuthenticationEntryPoint,
        AccessDeniedHandler paymentsAccessDeniedHandler,
        @Value("${payments.security.mtls.trust-forwarded-headers:false}") boolean trustForwardedHeaders,
        @Value("${payments.security.mtls.trusted-proxy-ips:}") List<String> trustedProxyIps
    ) {
        return new PaymentsSecurityFilter(
            bearerJwtVerifier,
            clockProvider.getIfAvailable(Clock::systemUTC),
            paymentsAuthenticationEntryPoint,
            paymentsAccessDeniedHandler,
            trustForwardedHeaders,
            trustedProxyIps == null ? Set.of() : Set.copyOf(trustedProxyIps)
        );
    }

    @Bean
    public SecurityFilterChain paymentsSecurityFilterChain(
        HttpSecurity http,
        PaymentsSecurityFilter paymentsSecurityFilter,
        AuthenticationEntryPoint paymentsAuthenticationEntryPoint,
        AccessDeniedHandler paymentsAccessDeniedHandler
    ) throws Exception {
        return http
            .csrf(AbstractHttpConfigurer::disable)
            .sessionManagement(session -> session.sessionCreationPolicy(SessionCreationPolicy.STATELESS))
            .authorizeHttpRequests(auth -> auth
                .requestMatchers("/actuator/health", "/actuator/health/**").permitAll()
                .anyRequest().authenticated()
            )
            .exceptionHandling(ex -> ex
                .authenticationEntryPoint(paymentsAuthenticationEntryPoint)
                .accessDeniedHandler(paymentsAccessDeniedHandler)
            )
            .addFilterBefore(paymentsSecurityFilter, UsernamePasswordAuthenticationFilter.class)
            .build();
    }

    private static void writeProblem(
        HttpServletRequest request,
        HttpServletResponse response,
        ObjectMapper mapper,
        HttpStatus status,
        String code,
        String title,
        String detail
    ) throws IOException {
        String requestId = request.getHeader("X-Request-ID");
        if (requestId != null && requestId.isBlank()) {
            requestId = null;
        }
        ProblemDetailsResponse body = new ProblemDetailsResponse(
            URI.create(PROBLEM_BASE_URI + code),
            title,
            status.value(),
            code,
            (detail == null || detail.isBlank()) ? title : detail,
            request.getRequestURI(),
            requestId
        );
        response.setStatus(status.value());
        response.setContentType(MediaType.APPLICATION_PROBLEM_JSON_VALUE);
        mapper.writeValue(response.getOutputStream(), body);
    }
}
