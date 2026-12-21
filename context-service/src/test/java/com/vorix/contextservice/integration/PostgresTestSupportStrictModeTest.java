package com.vorix.contextservice.integration;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class PostgresTestSupportStrictModeTest {

    @Test
    void shouldFailLoudlyWhenStrictModeIsEnabledAndDockerIsUnavailable() {
        assertThatThrownBy(() -> PostgresTestSupport.enforceStrictModeOrThrow(false, true))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("vorix.test.requireTestcontainers=true")
                .hasMessageContaining("Docker is unavailable");
    }

    @Test
    void shouldAllowExecutionWhenDockerIsAvailableOrStrictModeIsDisabled() {
        assertThatCode(() -> PostgresTestSupport.enforceStrictModeOrThrow(true, true))
                .doesNotThrowAnyException();
        assertThatCode(() -> PostgresTestSupport.enforceStrictModeOrThrow(false, false))
                .doesNotThrowAnyException();
    }
}
