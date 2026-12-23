package com.vorix.contextservice.job;

import java.time.Duration;
import java.util.concurrent.ThreadLocalRandom;
import java.util.regex.Pattern;

/**
 * Computes bounded exponential backoff with jitter and sanitizes/redacts failure diagnostics
 * so raw JWTs, secrets, passwords, or PEM blocks are never persisted to job or outbox error columns.
 */
public final class RetryBackoffPolicy {

    private static final int MAX_DIAGNOSTIC_LENGTH = 1000;
    private static final Pattern BEARER_PATTERN = Pattern.compile("(?i)Bearer\\s+[A-Za-z0-9._~+/=-]+");
    private static final Pattern SECRET_KV_PATTERN = Pattern.compile("(?i)(client_secret|password|secret|token|authorization)\\s*[:=]\\s*[^\\s,;\"']+");
    private static final Pattern PEM_PATTERN = Pattern.compile("-----BEGIN [A-Z ]+-----[\\s\\S]*?-----END [A-Z ]+-----");

    private RetryBackoffPolicy() {
    }

    public static double computeDelaySeconds(
            int attemptCount,
            Duration initialDelay,
            Duration maxDelay,
            double jitterFactor,
            Integer retryAfterSeconds
    ) {
        double baseSec = Math.max(0.05, initialDelay.toMillis() / 1000.0);
        double capSec = Math.max(baseSec, maxDelay.toMillis() / 1000.0);
        int exp = Math.max(0, Math.min(attemptCount - 1, 16));
        double exponential = Math.min(baseSec * Math.pow(2.0, exp), capSec);

        double clampedJitter = Math.max(0.0, Math.min(0.5, jitterFactor));
        double multiplier = clampedJitter > 0.0
                ? 1.0 + ThreadLocalRandom.current().nextDouble(0.0, clampedJitter)
                : 1.0;
        double computed = Math.min(exponential * multiplier, capSec * (1.0 + clampedJitter));

        if (retryAfterSeconds != null && retryAfterSeconds > 0) {
            return Math.max(computed, retryAfterSeconds.doubleValue());
        }
        return computed;
    }

    public static String sanitizeDiagnosticDetail(Throwable ex) {
        if (ex == null) {
            return "Unknown failure";
        }
        String msg = ex.getMessage();
        String combined = (msg == null || msg.isBlank())
                ? ex.getClass().getSimpleName()
                : ex.getClass().getSimpleName() + ": " + msg.trim();
        return sanitizeDiagnosticDetail(combined);
    }

    public static String sanitizeDiagnosticDetail(String raw) {
        if (raw == null || raw.isBlank()) {
            return "Unspecified failure";
        }
        String cleaned = PEM_PATTERN.matcher(raw).replaceAll("[REDACTED_PEM]");
        cleaned = BEARER_PATTERN.matcher(cleaned).replaceAll("Bearer [REDACTED]");
        cleaned = SECRET_KV_PATTERN.matcher(cleaned).replaceAll("$1=[REDACTED]");
        cleaned = cleaned.replace('\r', ' ').replace('\n', ' ').trim();
        return cleaned.length() <= MAX_DIAGNOSTIC_LENGTH
                ? cleaned
                : cleaned.substring(0, MAX_DIAGNOSTIC_LENGTH);
    }
}
