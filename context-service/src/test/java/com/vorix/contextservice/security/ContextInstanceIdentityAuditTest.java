package com.vorix.contextservice.security;

import com.vorix.contextservice.config.ContextInstanceIdentity;
import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * AUDIT-01: Verifies strict validation of vorix.instance.id (VORIX_INSTANCE_ID) and
 * distinct per-replica Kafka consumer group generation with zero shared fallback.
 */
class ContextInstanceIdentityAuditTest {

    private final ApplicationContextRunner contextRunner = new ApplicationContextRunner()
            .withUserConfiguration(ContextInstanceIdentity.class);

    @Test
    void shouldRejectMissingBlankAndInvalidInstanceIdsAtStartup() {
        // Missing property -> startup fails closed
        contextRunner.run(context -> assertThat(context).hasFailed());

        // Blank / whitespace-only -> startup fails closed
        contextRunner.withPropertyValues("vorix.instance.id=")
                .run(context -> assertThat(context).hasFailed());
        contextRunner.withPropertyValues("vorix.instance.id=   ")
                .run(context -> assertThat(context).hasFailed());

        // Invalid characters, leading punctuation, too short, too long
        for (String invalid : new String[]{
                "a",
                "-leading-dash",
                ".leading-dot",
                "has space",
                "../path-escape",
                "bad/slash",
                "bad\r\nid",
                "a".repeat(64)
        }) {
            assertThat(ContextInstanceIdentity.isValidInstanceId(invalid)).isFalse();
            assertThatThrownBy(() -> new ContextInstanceIdentity(invalid))
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining("vorix.instance.id");
        }
    }

    @Test
    void shouldProduceDistinctStableConsumerGroupsForDifferentReplicaIds() {
        ContextInstanceIdentity replica0 = new ContextInstanceIdentity("context-service-0");
        ContextInstanceIdentity replica1 = new ContextInstanceIdentity("context-service-1");
        ContextInstanceIdentity replica0Restarted = new ContextInstanceIdentity("context-service-0");

        assertThat(replica0.revocationConsumerGroupId())
                .isEqualTo("context-service-revocation-context-service-0");
        assertThat(replica1.revocationConsumerGroupId())
                .isEqualTo("context-service-revocation-context-service-1");
        assertThat(replica0.revocationConsumerGroupId())
                .isNotEqualTo(replica1.revocationConsumerGroupId());
        assertThat(replica0Restarted.revocationConsumerGroupId())
                .isEqualTo(replica0.revocationConsumerGroupId());
    }
}
