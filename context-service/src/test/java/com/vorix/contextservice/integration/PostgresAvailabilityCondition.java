package com.vorix.contextservice.integration;

import org.junit.jupiter.api.extension.ConditionEvaluationResult;
import org.junit.jupiter.api.extension.ExecutionCondition;
import org.junit.jupiter.api.extension.ExtensionContext;

/**
 * Evaluates PostgreSQL 16+ with pgvector >= 0.8.0 availability BEFORE Spring TestContext initialization.
 * - If strict Testcontainers mode (-Dvorix.test.requireTestcontainers=true) is active and Docker is unavailable,
 *   this throws IllegalStateException so the test suite FAILS loudly.
 * - If strict mode is false and neither Docker nor a pgvector-capable local PostgreSQL is available,
 *   this disables the integration test class with an explicit diagnostic so Surefire reports it as SKIPPED (never passed).
 */
public class PostgresAvailabilityCondition implements ExecutionCondition {

    @Override
    public ConditionEvaluationResult evaluateExecutionCondition(ExtensionContext context) {
        return PostgresTestSupport.evaluateAvailability();
    }
}
