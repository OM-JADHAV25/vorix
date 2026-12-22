package com.vorix.contextservice.security.correlation;

import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import org.slf4j.MDC;
import org.springframework.stereotype.Component;
import org.springframework.web.filter.OncePerRequestFilter;

import java.io.IOException;
import java.util.UUID;
import java.util.regex.Pattern;

/**
 * Validates and binds X-Correlation-Id strictly to MDC for the request lifecycle.
 * Uses \A...\z anchors to guarantee CR/LF and trailing newline injection are impossible.
 */
@Component
public class CorrelationIdFilter extends OncePerRequestFilter {

    public static final String CORRELATION_HEADER = "X-Correlation-Id";
    public static final String MDC_KEY = "correlationId";
    private static final Pattern SAFE_CORRELATION_ID = Pattern.compile("\\A[A-Za-z0-9._-]{1,128}\\z");

    public static boolean isValid(String candidate) {
        return candidate != null && SAFE_CORRELATION_ID.matcher(candidate).matches();
    }

    public static String sanitizeOrGenerate(String incoming) {
        return isValid(incoming) ? incoming : UUID.randomUUID().toString();
    }

    @Override
    protected void doFilterInternal(
            HttpServletRequest request,
            HttpServletResponse response,
            FilterChain filterChain
    ) throws ServletException, IOException {
        String correlationId = sanitizeOrGenerate(request.getHeader(CORRELATION_HEADER));
        MDC.put(MDC_KEY, correlationId);
        response.setHeader(CORRELATION_HEADER, correlationId);
        try {
            filterChain.doFilter(request, response);
        } finally {
            MDC.remove(MDC_KEY);
        }
    }
}
