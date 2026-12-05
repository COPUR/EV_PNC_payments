package com.evpnc.payments.security;

import com.evpnc.payments.api.ProblemDetailsResponse;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import java.io.IOException;
import java.net.URI;
import java.security.interfaces.RSAPublicKey;
import java.time.Clock;
import org.springframework.beans.factory.ObjectProvider;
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
        ObjectProvider<ObjectMapper> objectMapperProvider
    ) {
        ObjectMapper mapper = objectMapperProvider.getIfAvailable(() -> JsonMapper.builder().build());
        return new RsaBearerJwtVerifier(rsaPublicKeyProvider.getIfAvailable(), mapper);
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
        AccessDeniedHandler paymentsAccessDeniedHandler
    ) {
        return new PaymentsSecurityFilter(
            bearerJwtVerifier,
            clockProvider.getIfAvailable(Clock::systemUTC),
            paymentsAuthenticationEntryPoint,
            paymentsAccessDeniedHandler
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
