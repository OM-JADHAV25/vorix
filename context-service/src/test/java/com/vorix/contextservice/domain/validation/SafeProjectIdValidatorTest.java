package com.vorix.contextservice.domain.validation;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class SafeProjectIdValidatorTest {

    @Test
    void shouldAcceptValidSafeIntegerProjectIds() {
        assertThatCode(() -> SafeProjectIdValidator.requireValid(1L)).doesNotThrowAnyException();
        assertThatCode(() -> SafeProjectIdValidator.requireValid(42L)).doesNotThrowAnyException();
        assertThatCode(() -> SafeProjectIdValidator.requireValid(SafeProjectIdValidator.MAX_SAFE_PROJECT_ID))
                .doesNotThrowAnyException();
    }

    @Test
    void shouldRejectInvalidProjectIds() {
        assertThatThrownBy(() -> SafeProjectIdValidator.requireValid(null))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> SafeProjectIdValidator.requireValid(0L))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> SafeProjectIdValidator.requireValid(-10L))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> SafeProjectIdValidator.requireValid(SafeProjectIdValidator.MAX_SAFE_PROJECT_ID + 1L))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> SafeProjectIdValidator.requireValid(Long.MAX_VALUE))
                .isInstanceOf(IllegalArgumentException.class);
    }
}
